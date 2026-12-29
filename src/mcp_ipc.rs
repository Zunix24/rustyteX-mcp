// Authenticated, local-only communication between the MCP child and the GUI.

use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

const VERSION: u8 = 1;
const MAX_REQUEST_FRAME: usize = 1 << 20;
const MAX_RESPONSE_FRAME: usize = 16 << 20;
const QUEUE_LIMIT: usize = 16;
const MAX_CONNECTIONS: usize = 16;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub struct RequestCancellation {
    cancelled: AtomicBool,
    stream: Mutex<Option<TcpStream>>,
}

impl RequestCancellation {
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Ok(mut stream) = self.stream.lock() {
            if let Some(stream) = stream.take() {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
        }
    }

    fn register(&self, stream: &TcpStream) -> io::Result<()> {
        let clone = stream.try_clone()?;
        let mut active = self.stream.lock().map_err(|_| io::Error::other("MCP cancellation lock failed"))?;
        if self.is_cancelled() {
            let _ = clone.shutdown(std::net::Shutdown::Both);
            return Err(io::Error::new(io::ErrorKind::Interrupted, "MCP request was cancelled"));
        }
        *active = Some(clone);
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, rmcp::schemars::JsonSchema)]
pub struct Edit {
    pub start_char: usize,
    pub end_char: usize,
    pub replacement: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum AppRequest {
    GetStatus,
    ListFiles { directory: Option<String> },
    ReadFile { path: String },
    SearchProject { query: String, case_sensitive: bool, files: Vec<String> },
    GetActiveDocument,
    GetSelection,
    OpenFile { path: String },
    ProposeEdits { path: String, expected_revision: u64, edits: Vec<Edit> },
    CompileProject,
    GetCompileResult { job_id: String },
}

pub struct QueuedRequest {
    pub id: u64,
    pub request: AppRequest,
    pub reply: Sender<Result<serde_json::Value, String>>,
    pub cancelled: Arc<AtomicBool>,
}

#[derive(Serialize, Deserialize)]
struct Endpoint {
    port: u16,
    token: String,
}

#[derive(Serialize, Deserialize)]
struct Frame<T> {
    version: u8,
    id: u64,
    token: String,
    body: T,
}

#[derive(Serialize, Deserialize)]
struct ReplyFrame {
    version: u8,
    id: u64,
    result: Result<serde_json::Value, String>,
}

pub struct McpIpc {
    stop: Arc<AtomicBool>,
    endpoint_file: PathBuf,
    token: String,
    connections: Arc<AtomicUsize>,
    listener: Option<JoinHandle<()>>,
}

impl McpIpc {
    pub fn start() -> io::Result<(Self, Receiver<QueuedRequest>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let mut bytes = [0_u8; 32];
        getrandom::fill(&mut bytes).map_err(|e| io::Error::other(e.to_string()))?;
        let token = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let endpoint_file = endpoint_file()?;
        let endpoint = Endpoint { port, token: token.clone() };
        let contents = serde_json::to_vec(&endpoint).map_err(io::Error::other)?;
        if let Some(parent) = endpoint_file.parent() {
            fs::create_dir_all(parent)?;
            let metadata = fs::symlink_metadata(parent)?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "Unsafe MCP endpoint folder"));
            }
            set_private_dir(parent)?;
        }
        crate::store::write(&endpoint_file, &contents)?;
        if let Err(error) = set_private_file(&endpoint_file) {
            let _ = fs::remove_file(&endpoint_file);
            return Err(error);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let connections = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = mpsc::sync_channel(QUEUE_LIMIT);
        let listener_stop = stop.clone();
        let listener_connections = connections.clone();
        let listener_token = token.clone();
        let listener_thread = match thread::Builder::new().name("rustytex-mcp-ipc".into()).spawn(move || {
            while !listener_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, peer)) if peer.ip().is_loopback() => {
                        if !reserve_connection(&listener_connections, MAX_CONNECTIONS) {
                            continue;
                        }
                        let stop = listener_stop.clone();
                        let connections = listener_connections.clone();
                        let token = listener_token.clone();
                        let queue = tx.clone();
                        let worker = thread::Builder::new().name("rustytex-mcp-request".into()).spawn(move || {
                            serve_connection(stream, &token, &queue, &stop);
                            connections.fetch_sub(1, Ordering::Relaxed);
                        });
                        if worker.is_err() {
                            listener_connections.fetch_sub(1, Ordering::Relaxed);
                        }
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(40)),
                    Err(_) => thread::sleep(Duration::from_millis(100)),
                }
            }
        }) {
            Ok(thread) => thread,
            Err(error) => {
                if read_endpoint(&endpoint_file).is_ok_and(|e| e.token == token) {
                    let _ = fs::remove_file(&endpoint_file);
                }
                return Err(error);
            }
        };

        Ok((Self { stop, endpoint_file, token: endpoint.token, connections, listener: Some(listener_thread) }, rx))
    }

    pub fn active_requests(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }
}

impl Drop for McpIpc {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.listener.take() {
            let _ = thread.join();
        }
        if read_endpoint(&self.endpoint_file).is_ok_and(|e| e.token == self.token) {
            let _ = fs::remove_file(&self.endpoint_file);
        }
    }
}

fn endpoint_file() -> io::Result<PathBuf> {
    let config = crate::project::config_path().ok_or_else(|| io::Error::other("Could not find the user configuration folder"))?;
    let parent = config.parent().ok_or_else(|| io::Error::other("Could not find the user configuration folder"))?;
    Ok(parent.join("mcp").join("endpoint.json"))
}

#[cfg(unix)]
fn set_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn set_private_dir(_: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn set_private_file(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn set_private_file(_: &Path) -> io::Result<()> {
    Ok(())
}

fn read_endpoint(path: &Path) -> io::Result<Endpoint> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "Unsafe MCP endpoint file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "MCP endpoint permissions are too broad"));
        }
    }
    if metadata.len() > 4096 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "MCP endpoint file is too large"));
    }
    let mut contents = Vec::new();
    fs::File::open(path)?.take(4097).read_to_end(&mut contents)?;
    if contents.len() > 4096 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "MCP endpoint file is too large"));
    }
    serde_json::from_slice(&contents).map_err(io::Error::other)
}

pub fn request_gui_cancellable(request: AppRequest, cancellation: Arc<RequestCancellation>) -> Result<serde_json::Value, String> {
    if cancellation.is_cancelled() {
        return Err("The MCP request was cancelled.".into());
    }
    let path = endpoint_file().map_err(|e| format!("The rustyteX MCP endpoint is unavailable: {e}"))?;
    let endpoint = read_endpoint(&path).map_err(|_| {
        "No rustyteX GUI connection was found. Open rustyteX, open a project, and enable MCP from the bottom bar.".to_owned()
    })?;
    let address = SocketAddr::from(([127, 0, 0, 1], endpoint.port));
    let mut stream = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT)
        .map_err(|_| "Could not connect to the running rustyteX GUI. Check that MCP is enabled in the app.".to_owned())?;
    cancellation.register(&stream).map_err(|error| error.to_string())?;
    stream.set_read_timeout(Some(Duration::from_millis(100))).map_err(|e| e.to_string())?;
    stream.set_write_timeout(Some(Duration::from_millis(100))).map_err(|e| e.to_string())?;

    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let request = Frame { version: VERSION, id, token: endpoint.token, body: request };
    let write_deadline = Instant::now() + Duration::from_secs(5);
    write_frame_cancellable(&mut stream, &request, MAX_REQUEST_FRAME, &cancellation, write_deadline)
        .map_err(|e| format!("Could not send request to rustyteX: {e}"))?;
    let deadline = Instant::now() + RESPONSE_TIMEOUT;
    let reply: ReplyFrame = read_frame_cancellable(&mut stream, MAX_RESPONSE_FRAME, &cancellation, deadline)
        .map_err(|e| format!("The rustyteX GUI disconnected before replying: {e}"))?;
    if reply.version != VERSION || reply.id != id {
        return Err("The rustyteX GUI returned a mismatched IPC response.".into());
    }
    reply.result
}

#[cfg(test)]
fn request_gui_at(path: &Path, request: AppRequest) -> Result<serde_json::Value, String> {
    let endpoint = read_endpoint(path).map_err(|_| {
        "No rustyteX GUI connection was found. Open rustyteX, open a project, and enable MCP from the bottom bar.".to_owned()
    })?;
    let address = SocketAddr::from(([127, 0, 0, 1], endpoint.port));
    let mut stream = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT)
        .map_err(|_| "Could not connect to the running rustyteX GUI. Check that MCP is enabled in the app.".to_owned())?;
    stream.set_read_timeout(Some(RESPONSE_TIMEOUT)).map_err(|e| e.to_string())?;
    stream.set_write_timeout(Some(Duration::from_secs(5))).map_err(|e| e.to_string())?;

    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    write_frame_limited(&mut stream, &Frame { version: VERSION, id, token: endpoint.token, body: request }, MAX_REQUEST_FRAME)
        .map_err(|e| format!("Could not send request to rustyteX: {e}"))?;
    let reply: ReplyFrame = read_frame(&mut stream).map_err(|e| format!("The rustyteX GUI disconnected before replying: {e}"))?;
    if reply.version != VERSION || reply.id != id {
        return Err("The rustyteX GUI returned a mismatched IPC response.".into());
    }
    reply.result
}

fn serve_connection(mut stream: TcpStream, token: &str, queue: &SyncSender<QueuedRequest>, stop: &AtomicBool) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let frame: Frame<AppRequest> = match read_frame_limited(&mut stream, MAX_REQUEST_FRAME) {
        Ok(frame) => frame,
        Err(_) => return,
    };
    if frame.version != VERSION {
        let _ = write_frame(
            &mut stream,
            &ReplyFrame { version: VERSION, id: frame.id, result: Err("Unsupported local IPC protocol version.".into()) },
        );
        return;
    }
    if !constant_time_eq(frame.token.as_bytes(), token.as_bytes()) {
        let _ = write_frame(
            &mut stream,
            &ReplyFrame { version: VERSION, id: frame.id, result: Err("Local IPC authentication failed.".into()) },
        );
        return;
    }

    let (reply, result) = mpsc::channel();
    let cancelled = Arc::new(AtomicBool::new(false));
    let queued = QueuedRequest { id: frame.id, request: frame.body, reply, cancelled: cancelled.clone() };
    if queue.try_send(queued).is_err() {
        let _ = write_frame(
            &mut stream,
            &ReplyFrame { version: VERSION, id: frame.id, result: Err("The app request queue is full. Try again shortly.".into()) },
        );
        return;
    }
    let _ = stream.set_nonblocking(true);
    let deadline = Instant::now() + RESPONSE_TIMEOUT;
    loop {
        if stop.load(Ordering::Relaxed) {
            cancelled.store(true, Ordering::Release);
            return;
        }
        let mut probe = [0_u8; 1];
        match stream.peek(&mut probe) {
            Ok(0) => {
                cancelled.store(true, Ordering::Release);
                return;
            }
            Ok(_) => {
                cancelled.store(true, Ordering::Release);
                return;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => {
                cancelled.store(true, Ordering::Release);
                return;
            }
        }
        match result.recv_timeout(Duration::from_millis(20)) {
            Ok(result) => {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                let _ = write_frame(&mut stream, &ReplyFrame { version: VERSION, id: frame.id, result });
                return;
            }
            Err(RecvTimeoutError::Disconnected) => {
                cancelled.store(true, Ordering::Release);
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
        if Instant::now() >= deadline {
            cancelled.store(true, Ordering::Release);
            let _ = stream.set_nonblocking(false);
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            let _ = write_frame(
                &mut stream,
                &ReplyFrame {
                    version: VERSION,
                    id: frame.id,
                    result: Err("Timed out waiting for rustyteX to handle the MCP request.".into()),
                },
            );
            return;
        }
    }
}

fn write_frame<T: Serialize>(stream: &mut TcpStream, frame: &T) -> io::Result<()> {
    write_frame_limited(stream, frame, MAX_RESPONSE_FRAME)
}

fn write_frame_limited<T: Serialize>(stream: &mut TcpStream, frame: &T, limit: usize) -> io::Result<()> {
    let bytes = serde_json::to_vec(frame).map_err(io::Error::other)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "IPC frame size is invalid"));
    }
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(&bytes)?;
    stream.flush()
}

#[cfg(test)]
fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream) -> io::Result<T> {
    read_frame_limited(stream, MAX_RESPONSE_FRAME)
}

fn read_frame_limited<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream, limit: usize) -> io::Result<T> {
    let mut size = [0_u8; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    if size == 0 || size > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "IPC frame size is invalid"));
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

fn check_cancellation(cancellation: &RequestCancellation, deadline: Instant) -> io::Result<()> {
    if cancellation.is_cancelled() {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "MCP request was cancelled"));
    }
    if Instant::now() >= deadline {
        return Err(io::Error::new(io::ErrorKind::TimedOut, "MCP IPC operation timed out"));
    }
    Ok(())
}

fn write_frame_cancellable<T: Serialize>(
    stream: &mut TcpStream,
    frame: &T,
    limit: usize,
    cancellation: &RequestCancellation,
    deadline: Instant,
) -> io::Result<()> {
    let bytes = serde_json::to_vec(frame).map_err(io::Error::other)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "IPC frame size is invalid"));
    }
    write_all_cancellable(stream, &(bytes.len() as u32).to_be_bytes(), cancellation, deadline)?;
    write_all_cancellable(stream, &bytes, cancellation, deadline)
}

fn write_all_cancellable(stream: &mut TcpStream, bytes: &[u8], cancellation: &RequestCancellation, deadline: Instant) -> io::Result<()> {
    let mut written = 0;
    while written < bytes.len() {
        check_cancellation(cancellation, deadline)?;
        match stream.write(&bytes[written..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "could not write complete IPC frame")),
            Ok(count) => written += count,
            Err(error) if matches!(error.kind(), io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn read_frame_cancellable<T: for<'de> Deserialize<'de>>(
    stream: &mut TcpStream,
    limit: usize,
    cancellation: &RequestCancellation,
    deadline: Instant,
) -> io::Result<T> {
    let mut size = [0_u8; 4];
    read_exact_cancellable(stream, &mut size, cancellation, deadline)?;
    let size = u32::from_be_bytes(size) as usize;
    if size == 0 || size > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "IPC frame size is invalid"));
    }
    let mut bytes = vec![0; size];
    read_exact_cancellable(stream, &mut bytes, cancellation, deadline)?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

fn read_exact_cancellable(
    stream: &mut TcpStream,
    bytes: &mut [u8],
    cancellation: &RequestCancellation,
    deadline: Instant,
) -> io::Result<()> {
    let mut read = 0;
    while read < bytes.len() {
        check_cancellation(cancellation, deadline)?;
        match stream.read(&mut bytes[read..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "IPC peer disconnected")),
            Ok(count) => read += count,
            Err(error) if matches!(error.kind(), io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn reserve_connection(connections: &AtomicUsize, limit: usize) -> bool {
    let mut active = connections.load(Ordering::Relaxed);
    loop {
        if active >= limit {
            return false;
        }
        match connections.compare_exchange_weak(active, active + 1, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(current) => active = current,
        }
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for i in 0..left.len().max(right.len()) {
        difference |= usize::from(left.get(i).copied().unwrap_or(0) ^ right.get(i).copied().unwrap_or(0));
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn framed_messages_round_trip_and_reject_oversized_data() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let frame: Frame<AppRequest> = read_frame(&mut stream).unwrap();
            assert_eq!(frame.id, 7);
            assert!(matches!(frame.body, AppRequest::GetStatus));
        });
        let mut stream = TcpStream::connect(address).unwrap();
        write_frame(&mut stream, &Frame { version: VERSION, id: 7, token: "secret".into(), body: AppRequest::GetStatus }).unwrap();
        peer.join().unwrap();
        assert!(write_frame_limited(&mut stream, &"x".repeat(MAX_REQUEST_FRAME), MAX_REQUEST_FRAME).is_err());
    }

    #[test]
    fn authentication_comparison_rejects_mismatches() {
        assert!(constant_time_eq(b"token", b"token"));
        assert!(!constant_time_eq(b"token", b"other"));
        assert!(!constant_time_eq(b"token", b"token-long"));
    }

    #[test]
    fn connection_limit_allows_parallel_requests_without_exceeding_bound() {
        let active = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..MAX_CONNECTIONS {
            let active = active.clone();
            threads.push(thread::spawn(move || assert!(reserve_connection(&active, MAX_CONNECTIONS))));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(active.load(Ordering::Acquire), MAX_CONNECTIONS);
        assert!(!reserve_connection(&active, MAX_CONNECTIONS));
        for _ in 0..MAX_CONNECTIONS {
            active.fetch_sub(1, Ordering::AcqRel);
        }
        assert!(reserve_connection(&active, MAX_CONNECTIONS));
    }

    #[test]
    fn unauthenticated_requests_are_rejected_before_the_app_queue() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let (queue, requests) = mpsc::sync_channel(2);
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = stop.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(stream, "expected-token", &queue, &server_stop);
        });
        let mut client = TcpStream::connect(address).unwrap();
        write_frame(&mut client, &Frame { version: VERSION, id: 21, token: "wrong-token".into(), body: AppRequest::GetStatus }).unwrap();
        let reply: ReplyFrame = read_frame(&mut client).unwrap();
        assert_eq!(reply.id, 21);
        assert!(reply.result.unwrap_err().contains("authentication"));
        assert!(requests.try_recv().is_err());
        server.join().unwrap();
    }

    #[test]
    fn malformed_and_oversized_frames_are_rejected() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            assert!(read_frame::<Frame<AppRequest>>(&mut stream).is_err());
        });
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(&1_u32.to_be_bytes()).unwrap();
        stream.write_all(b"{").unwrap();
        peer.join().unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            assert!(read_frame_limited::<Frame<AppRequest>>(&mut stream, MAX_REQUEST_FRAME).is_err());
        });
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(&((MAX_REQUEST_FRAME as u32) + 1).to_be_bytes()).unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn disconnect_marks_an_approval_request_cancelled() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let (queue, requests) = mpsc::sync_channel(2);
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = stop.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(stream, "token", &queue, &server_stop);
        });
        let mut client = TcpStream::connect(address).unwrap();
        write_frame(&mut client, &Frame { version: VERSION, id: 22, token: "token".into(), body: AppRequest::CompileProject }).unwrap();
        let request = requests.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!request.cancelled.load(Ordering::Acquire));
        drop(client);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !request.cancelled.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(request.cancelled.load(Ordering::Acquire));
        drop(request);
        server.join().unwrap();
    }

    #[test]
    fn cancelling_a_client_request_closes_its_registered_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut probe = [0_u8; 1];
            stream.read(&mut probe).unwrap()
        });
        let client = TcpStream::connect(address).unwrap();
        let cancellation = RequestCancellation::default();
        cancellation.register(&client).unwrap();
        cancellation.cancel();
        assert_eq!(server.join().unwrap(), 0);
    }

    #[test]
    fn missing_and_stale_endpoints_return_actionable_errors() {
        let folder = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-endpoint");
        fs::create_dir_all(&folder).unwrap();
        let endpoint = folder.join("endpoint.json");
        let missing = request_gui_at(&endpoint, AppRequest::GetStatus).unwrap_err();
        assert!(missing.contains("Open rustyteX"));

        fs::write(&endpoint, vec![b'x'; 4097]).unwrap();
        set_private_file(&endpoint).unwrap();
        assert!(read_endpoint(&endpoint).is_err());
        fs::write(&endpoint, serde_json::to_vec(&Endpoint { port: 0, token: "token".into() }).unwrap()).unwrap();
        set_private_file(&endpoint).unwrap();
        let stale = request_gui_at(&endpoint, AppRequest::GetStatus).unwrap_err();
        assert!(stale.contains("Could not connect"));
        let _ = fs::remove_dir_all(folder);
    }
}
