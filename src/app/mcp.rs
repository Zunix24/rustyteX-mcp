// Handles MCP requests on the UI thread, where project and editor state belong.

use super::*;
use crate::mcp_ipc::{AppRequest, Edit, McpIpc, QueuedRequest};
use eframe::egui::text::{CCursor, CCursorRange};
use eframe::egui::text_edit::TextEditState;
use serde_json::{json, Value};
use std::io::Read;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, Sender, TryRecvError};

const MAX_EDITS: usize = 32;
const MAX_REPLACEMENT_CHARS: usize = 128_000;
const MAX_SEARCH_RESULTS: usize = 100;
const MAX_SEARCH_FILES: usize = 10_000;
const MAX_SEARCH_BYTES: usize = 32 << 20;
const MAX_LOG_CHARS: usize = 16_000;
const MAX_DIAGNOSTICS: usize = 100;
const MAX_COMPILE_JOBS: usize = 8;

pub struct CompileJob {
    pub state: &'static str,
    pub success: Option<bool>,
    pub log: String,
    pub diagnostics: Vec<Value>,
    pub diagnostics_truncated: bool,
}

fn match_in_line(line: &str, query: &str, case_sensitive: bool) -> Option<usize> {
    if case_sensitive {
        return line.find(query);
    }
    let folded_query = query.to_lowercase();
    let mut folded_line = String::new();
    let mut original_offsets = Vec::new();
    for (original_byte, character) in line.char_indices() {
        let folded = character.to_lowercase().to_string();
        original_offsets.extend(std::iter::repeat_n(original_byte, folded.len()));
        folded_line.push_str(&folded);
    }
    let folded_byte = folded_line.find(&folded_query)?;
    original_offsets.get(folded_byte).copied()
}

pub enum ApprovalKind {
    Edit { path: String, expected_revision: u64, caret_after: usize, original: String, proposed: String, preview: String },
    Compile { job_id: String, project_root: PathBuf },
}

pub struct PendingApproval {
    pub id: u64,
    pub kind: ApprovalKind,
    reply: Sender<Result<Value, String>>,
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

struct EditRequest {
    id: u64,
    path: String,
    expected_revision: u64,
    edits: Vec<Edit>,
    reply: Sender<Result<Value, String>>,
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl App {
    pub fn set_mcp_enabled(&mut self, enabled: bool) {
        if enabled == self.cfg.mcp_enabled {
            return;
        }
        if enabled {
            match McpIpc::start() {
                Ok((server, requests)) => {
                    self.mcp_ipc = Some(server);
                    self.mcp_requests = Some(requests);
                    self.cfg.mcp_enabled = true;
                    self.toast(t!("The local MCP connection is ready"), false);
                }
                Err(error) => {
                    self.toast(t!("Could not start the MCP connection: {reason}", reason = error), true);
                }
            }
        } else {
            if let Some(pending) = self.mcp_pending.take() {
                if let ApprovalKind::Compile { job_id, .. } = &pending.kind {
                    if let Some(job) = self.mcp_jobs.get_mut(job_id) {
                        job.state = "cancelled";
                        job.success = Some(false);
                        job.log = "The local MCP integration was disabled before approval.".into();
                    }
                }
                let _ = pending.reply.send(Err("The local MCP integration was disabled.".into()));
            }
            self.mcp_requests = None;
            self.mcp_ipc = None;
            self.cfg.mcp_enabled = false;
            self.toast(t!("The local MCP connection is off"), false);
        }
        save_config(&self.cfg);
    }

    pub fn poll_mcp(&mut self, ctx: &egui::Context) {
        for _ in 0..4 {
            let request = match self.mcp_requests.as_ref().map(Receiver::try_recv) {
                Some(Ok(request)) => request,
                Some(Err(TryRecvError::Disconnected)) => {
                    self.mcp_requests = None;
                    self.mcp_ipc = None;
                    self.cfg.mcp_enabled = false;
                    save_config(&self.cfg);
                    self.toast(t!("The local MCP connection stopped"), true);
                    break;
                }
                Some(Err(TryRecvError::Empty)) | None => break,
            };
            self.handle_mcp(request, ctx);
        }
        let disconnected = self.mcp_pending.as_ref().is_some_and(|pending| pending.cancelled.load(Ordering::Acquire));
        if disconnected {
            if let Some(pending) = self.mcp_pending.take() {
                if let ApprovalKind::Compile { job_id, .. } = &pending.kind {
                    if let Some(job) = self.mcp_jobs.get_mut(job_id) {
                        job.state = "cancelled";
                        job.success = Some(false);
                        job.log = "The MCP client disconnected before approval.".into();
                    }
                }
                let _ = pending.reply.send(Err("The MCP client disconnected before approval.".into()));
            }
        }
        if self.mcp_requests.is_some() {
            ctx.request_repaint_after(Duration::from_millis(100));
        }
    }

    fn handle_mcp(&mut self, queued: QueuedRequest, ctx: &egui::Context) {
        let QueuedRequest { id, request, reply, cancelled } = queued;
        let result = match request {
            AppRequest::GetStatus => self.mcp_status(),
            AppRequest::ListFiles { directory } => {
                let Some(project) = self.project.as_ref() else {
                    let _ = reply.send(Err("No project is open. Open a project in rustyteX, then retry.".into()));
                    return;
                };
                let mut files =
                    project.items.iter().take(MAX_SEARCH_FILES + 1).map(|item| (item.rel.clone(), item.is_dir)).collect::<Vec<_>>();
                let truncated = files.len() > MAX_SEARCH_FILES || project.items.len() > files.len();
                files.truncate(MAX_SEARCH_FILES);
                let root = project.root.clone();
                let generated_pdf =
                    project.document().map(|document| Path::new(&document).with_extension("pdf").to_string_lossy().replace('\\', "/"));
                spawn_mcp_work(reply, move || list_files_snapshot(root, directory, files, generated_pdf, truncated));
                return;
            }
            AppRequest::ReadFile { path } => {
                if !project::is_text(&path) {
                    let _ = reply.send(Err("Only supported text files can be read.".into()));
                    return;
                }
                let Some(project) = self.project.as_ref() else {
                    let _ = reply.send(Err("No project is open. Open a project in rustyteX, then retry.".into()));
                    return;
                };
                if let Err(error) = safe_path(&project.root, &path, false) {
                    let _ = reply.send(Err(error));
                    return;
                }
                if project.active.as_deref() == Some(path.as_str()) {
                    let _ = reply.send(bounded_text_result(&project.buffer));
                    return;
                }
                let root = project.root.clone();
                spawn_mcp_work(reply, move || {
                    let path = safe_path(&root, &path, false)?;
                    read_supported_text(&path)
                });
                return;
            }
            AppRequest::SearchProject { query, case_sensitive, files } => {
                if let Err(error) = validate_search(&query, &files) {
                    let _ = reply.send(Err(error));
                    return;
                }
                let Some(project) = self.project.as_ref() else {
                    let _ = reply.send(Err("No project is open. Open a project in rustyteX, then retry.".into()));
                    return;
                };
                let file_limit = project.items.iter().filter(|item| !item.is_dir && project::is_text(&item.rel)).count();
                let files_to_search = project
                    .items
                    .iter()
                    .filter(|item| !item.is_dir && project::is_text(&item.rel))
                    .take(MAX_SEARCH_FILES)
                    .map(|item| item.rel.clone())
                    .collect::<Vec<_>>();
                let truncated_files = file_limit > files_to_search.len();
                let root = project.root.clone();
                let active = project.active.clone();
                let buffer = project.buffer.clone();
                spawn_mcp_work(reply, move || {
                    search_snapshot(SearchSnapshot {
                        root,
                        files: files_to_search,
                        truncated: truncated_files,
                        active,
                        active_text: buffer,
                        query,
                        case_sensitive,
                        filters: files,
                    })
                });
                return;
            }
            AppRequest::GetActiveDocument => self.mcp_active_document(),
            AppRequest::GetSelection => self.mcp_selection(),
            AppRequest::OpenFile { path } => self.mcp_open_file(&path),
            AppRequest::ProposeEdits { path, expected_revision, edits } => {
                self.mcp_propose_edits(EditRequest { id, path, expected_revision, edits, reply, cancelled }, ctx);
                return;
            }
            AppRequest::CompileProject => {
                self.mcp_propose_compile(id, reply, cancelled);
                return;
            }
            AppRequest::GetCompileResult { job_id } => self.mcp_compile_result(&job_id),
        };
        let _ = reply.send(result);
    }

    fn mcp_status(&self) -> Result<Value, String> {
        let project = self.project.as_ref();
        Ok(json!({
            "connected": self.mcp_ipc.is_some(),
            "project_open": project.is_some(),
            "project_name": project.map(ProjectState::name),
            "active_path": project.and_then(|p| p.active.clone()),
            "dirty": project.is_some_and(ProjectState::dirty),
            "revision": project.map(|_| self.revision),
        }))
    }

    fn mcp_active_document(&self) -> Result<Value, String> {
        let project = self.require_project()?;
        let path = project.active.as_ref().ok_or_else(|| "No active text document is open.".to_owned())?;
        safe_path(&project.root, path, false)?;
        bounded_text_result(&project.buffer).map(|mut result| {
            result["path"] = json!(path);
            result["dirty"] = json!(project.dirty());
            result["revision"] = json!(self.revision);
            result
        })
    }

    fn mcp_selection(&self) -> Result<Value, String> {
        let project = self.require_project()?;
        let path = project.active.as_ref().ok_or_else(|| "No active text document is open.".to_owned())?;
        safe_path(&project.root, path, false)?;
        let range = self.selection.clone().unwrap_or(self.caret..self.caret);
        let chars: Vec<char> = project.buffer.chars().collect();
        if range.start > range.end || range.end > chars.len() {
            return Err("The editor selection is out of date. Read the active document again.".into());
        }
        Ok(json!({
            "path": path,
            "revision": self.revision,
            "range": [range.start, range.end],
            "text": chars[range].iter().collect::<String>(),
            "empty": self.selection.as_ref().is_none_or(|r| r.is_empty()),
        }))
    }

    fn mcp_open_file(&mut self, rel: &str) -> Result<Value, String> {
        let root = self.require_project()?.root.clone();
        if !project::is_text(rel) {
            return Err("Only supported text files can be opened through MCP.".into());
        }
        safe_path(&root, rel, false)?;
        if self.select_file(rel) && self.project.as_ref().and_then(|p| p.active.as_deref()) == Some(rel) {
            Ok(json!({"opened": true, "path": rel, "revision": self.revision}))
        } else {
            Err("rustyteX could not open that file. Save the current document or resolve the app message, then try again.".into())
        }
    }

    fn mcp_propose_edits(&mut self, request: EditRequest, ctx: &egui::Context) {
        let EditRequest { id, path: rel, expected_revision, edits, reply, cancelled } = request;
        if cancelled.load(Ordering::Acquire) {
            let _ = reply.send(Err("The MCP client disconnected before the edit could be reviewed.".into()));
            return;
        }
        let result = self.prepare_edits(&rel, expected_revision, &edits);
        let (original, proposed, preview, caret_after) = match result {
            Ok(values) => values,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        if self.mcp_pending.is_some() {
            let _ = reply.send(Err("Another MCP approval is already waiting. Finish it before proposing more edits.".into()));
            return;
        }
        self.mcp_pending = Some(PendingApproval {
            id,
            kind: ApprovalKind::Edit { path: rel, expected_revision, caret_after, original, proposed, preview },
            reply,
            cancelled,
        });
        ctx.request_repaint();
    }

    fn prepare_edits(&self, rel: &str, expected_revision: u64, edits: &[Edit]) -> Result<(String, String, String, usize), String> {
        let project = self.require_project()?;
        if project.active.as_deref() != Some(rel) {
            return Err("Edits are limited to the active document. Call open_file first.".into());
        }
        if !project::is_text(rel) {
            return Err("Edits are limited to supported text files.".into());
        }
        safe_path(&project.root, rel, false)?;
        if self.revision != expected_revision {
            return Err("The active document changed since it was read. Read it again before proposing edits.".into());
        }
        let original = project.buffer.clone();
        let (proposed, preview, caret_after) = edit_proposal(&original, edits)?;
        Ok((original, proposed, preview, caret_after))
    }

    fn mcp_propose_compile(
        &mut self,
        id: u64,
        reply: Sender<Result<Value, String>>,
        cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) {
        if cancelled.load(Ordering::Acquire) {
            let _ = reply.send(Err("The MCP client disconnected before compilation could be reviewed.".into()));
            return;
        }
        let Some(project) = self.project.as_ref() else {
            let _ = reply.send(Err("Open a project in rustyteX before requesting compilation.".into()));
            return;
        };
        if self.mcp_pending.is_some() {
            let _ = reply.send(Err("Another MCP approval is already waiting.".into()));
        } else if self.mcp_active_job.is_some() {
            let _ = reply.send(Err("An MCP compile job is already running. Wait for it to finish before starting another.".into()));
        } else if self.compile_rx.is_some() {
            let _ = reply
                .send(Err("rustyteX is already compiling this project. Wait for it to finish before requesting an MCP compile.".into()));
        } else {
            if self.mcp_jobs.len() >= MAX_COMPILE_JOBS {
                if let Some(oldest) = self.mcp_jobs.keys().next().cloned() {
                    self.mcp_jobs.remove(&oldest);
                }
            }
            let job_id = format!("mcp-{}-{id}", std::process::id());
            let project_root = project.root.clone();
            self.mcp_jobs.insert(
                job_id.clone(),
                CompileJob {
                    state: "awaiting_approval",
                    success: None,
                    log: String::new(),
                    diagnostics: Vec::new(),
                    diagnostics_truncated: false,
                },
            );
            let response = reply.clone();
            self.mcp_pending =
                Some(PendingApproval { id, kind: ApprovalKind::Compile { job_id: job_id.clone(), project_root }, reply, cancelled });
            let _ = response.send(Ok(json!({"job_id": job_id, "state": "awaiting_approval"})));
        }
    }

    fn mcp_compile_result(&self, id: &str) -> Result<Value, String> {
        let job = self.mcp_jobs.get(id).ok_or_else(|| "No MCP compile job has that ID.".to_owned())?;
        Ok(json!({
            "job_id": id,
            "state": job.state,
            "success": job.success,
            "diagnostics": job.diagnostics,
            "diagnostics_truncated": job.diagnostics_truncated,
            "log_excerpt": job.log,
        }))
    }

    fn require_project(&self) -> Result<&ProjectState, String> {
        self.project.as_ref().ok_or_else(|| "No project is open. Open a project in rustyteX, then retry.".to_owned())
    }

    pub fn approve_mcp(&mut self, ctx: &egui::Context) {
        let Some(pending) = self.mcp_pending.take() else {
            return;
        };
        if pending.cancelled.load(Ordering::Acquire) {
            if let ApprovalKind::Compile { job_id, .. } = &pending.kind {
                if let Some(job) = self.mcp_jobs.get_mut(job_id) {
                    job.state = "cancelled";
                    job.success = Some(false);
                    job.log = "The MCP client disconnected before approval.".into();
                }
            }
            let _ = pending.reply.send(Err("The MCP client disconnected before approval.".into()));
            return;
        }
        match pending.kind {
            ApprovalKind::Edit { path, expected_revision, caret_after, original, proposed, .. } => {
                let result = self.apply_approved_edit(ctx, &path, expected_revision, caret_after, &original, proposed);
                let _ = pending.reply.send(result);
            }
            ApprovalKind::Compile { job_id, project_root } => {
                if self.project.as_ref().is_none_or(|project| project.root != project_root) {
                    if let Some(job) = self.mcp_jobs.get_mut(&job_id) {
                        job.state = "failed";
                        job.success = Some(false);
                        job.log = "The active project changed before compilation was approved.".into();
                    }
                    let _ = pending
                        .reply
                        .send(Err("The active project changed before compilation was approved. Request compilation again.".into()));
                    return;
                }
                if self.compile_rx.is_some() {
                    if let Some(job) = self.mcp_jobs.get_mut(&job_id) {
                        job.state = "failed";
                        job.success = Some(false);
                        job.log = "rustyteX started another compilation while MCP approval was waiting.".into();
                    }
                    let _ = pending.reply.send(Err(
                        "rustyteX started another compilation while MCP approval was waiting. Try again when it has finished.".into(),
                    ));
                    return;
                }
                self.start_compile(ctx);
                if self.compile_rx.is_none() {
                    let message = if self.log.is_empty() { self.compile_msg.clone() } else { self.log.clone() };
                    let safe_message = tail_chars(&self.redact_private_paths(&message), MAX_LOG_CHARS);
                    let log = safe_message.clone();
                    if let Some(job) = self.mcp_jobs.get_mut(&job_id) {
                        job.state = "failed";
                        job.success = Some(false);
                        job.log = log;
                    }
                    let _ = pending.reply.send(Err(format!("rustyteX could not start compilation: {safe_message}")));
                } else {
                    if let Some(job) = self.mcp_jobs.get_mut(&job_id) {
                        job.state = "running";
                    }
                    self.mcp_active_job = Some(job_id.clone());
                }
            }
        }
    }

    pub fn reject_mcp(&mut self) {
        let Some(pending) = self.mcp_pending.take() else {
            return;
        };
        if let ApprovalKind::Compile { job_id, .. } = &pending.kind {
            if let Some(job) = self.mcp_jobs.get_mut(job_id) {
                job.state = "rejected";
                job.success = Some(false);
                job.log = "The user rejected the MCP compile request.".into();
            }
        } else {
            let _ = pending.reply.send(Err("The user rejected the MCP request.".into()));
        }
    }

    fn apply_approved_edit(
        &mut self,
        ctx: &egui::Context,
        rel: &str,
        expected_revision: u64,
        caret_after: usize,
        original: &str,
        proposed: String,
    ) -> Result<Value, String> {
        let Some(project) = self.project.as_mut() else {
            return Err("The project was closed before the edits were approved.".into());
        };
        if project.active.as_deref() != Some(rel) || project.buffer != original || self.revision != expected_revision {
            return Err("The active document changed while approval was waiting. Read it again and propose the edits again.".into());
        }
        let caret = caret_after.min(proposed.chars().count());
        let id = crate::editor::editor_id(rel);
        let mut state = TextEditState::load(ctx, id).unwrap_or_default();
        let mut undoer = state.undoer();
        let before = (CCursorRange::one(CCursor::new(self.caret)), original.to_owned());
        let after = (CCursorRange::one(CCursor::new(caret)), proposed.clone());
        undoer.add_undo(&before);
        undoer.add_undo(&after);
        state.set_undoer(undoer);
        state.cursor.set_char_range(Some(CCursorRange::one(CCursor::new(caret))));
        state.store(ctx, id);

        project.buffer = proposed;
        self.caret = caret;
        self.selection = Some(caret..caret);
        self.text_changed();
        if let Some(project) = self.project.as_mut() {
            project.update_index();
        }
        self.recompile = self.cfg.live_preview;
        ctx.request_repaint();
        Ok(json!({"applied": true, "path": rel, "revision": self.revision, "dirty": true}))
    }

    pub fn finish_mcp_compile(&mut self, success: bool) {
        let Some(id) = self.mcp_active_job.take() else {
            return;
        };
        let log = tail_chars(&self.redact_private_paths(&self.log), MAX_LOG_CHARS);
        let diagnostics_truncated = self.errors.len() > MAX_DIAGNOSTICS;
        let diagnostics = self
            .errors
            .iter()
            .take(MAX_DIAGNOSTICS)
            .map(|problem| {
                json!({
                    "title": bounded_chars(&self.redact_private_paths(&problem.title), 2000),
                    "advice": bounded_chars(&self.redact_private_paths(&problem.advice), 4000),
                    "warning": problem.warning,
                    "path": problem.place.as_ref().and_then(|(path, _)| {
                        self.project
                            .as_ref()
                            .and_then(|project| safe_path(&project.root, path, false).ok().map(|_| path.clone()))
                    }),
                    "line": problem.place.as_ref().map(|(_, line)| line),
                })
            })
            .collect();
        if let Some(job) = self.mcp_jobs.get_mut(&id) {
            job.state = "completed";
            job.success = Some(success);
            job.log = log;
            job.diagnostics = diagnostics;
            job.diagnostics_truncated = diagnostics_truncated;
        }
        while self.mcp_jobs.len() > MAX_COMPILE_JOBS {
            if let Some(oldest) = self.mcp_jobs.keys().find(|job| **job != id).cloned() {
                self.mcp_jobs.remove(&oldest);
            } else {
                break;
            }
        }
    }

    pub fn abort_mcp_compile(&mut self) {
        let Some(id) = self.mcp_active_job.take() else {
            return;
        };
        if let Some(job) = self.mcp_jobs.get_mut(&id) {
            job.state = "failed";
            job.success = Some(false);
            job.log = "The project changed or closed before compilation finished.".into();
        }
    }

    pub fn mcp_connection_count(&self) -> usize {
        self.mcp_ipc.as_ref().map_or(0, McpIpc::active_requests)
    }

    pub fn redact_private_paths(&self, text: &str) -> String {
        let mut result = text.to_owned();
        if let Some(project) = self.project.as_ref() {
            for path in [project.root.clone(), fs::canonicalize(&project.root).unwrap_or_default()] {
                if let Some(path) = path.to_str().filter(|path| !path.is_empty()) {
                    result = result.replace(path, "<project>");
                    result = result.replace(&path.replace('\\', "/"), "<project>");
                }
            }
        }
        if let Some(home) = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }) {
            let home = home.to_string_lossy();
            if !home.is_empty() {
                result = result.replace(home.as_ref(), "~");
            }
        }
        let mut redacted = String::with_capacity(result.len());
        let mut token = String::new();
        for character in result.chars() {
            if character.is_whitespace() {
                redacted.push_str(&redact_absolute_path_token(&token));
                token.clear();
                redacted.push(character);
            } else {
                token.push(character);
            }
        }
        redacted.push_str(&redact_absolute_path_token(&token));
        redacted
    }

    pub fn set_mcp_window(&mut self, open: bool) {
        self.mcp_config_open = open;
    }

    pub fn mcp_window(&mut self, ctx: &egui::Context) {
        let mut show_config = self.mcp_config_open;
        if show_config {
            let mut enabled = self.cfg.mcp_enabled;
            egui::Window::new(t!("MCP integration"))
                .id(egui::Id::unique("mcp-integration"))
                .collapsible(false)
                .resizable(false)
                .open(&mut show_config)
                .show(ctx, |ui| {
                    ui.set_min_width(440.0);
                    if ui.checkbox(&mut enabled, t!("Enable local MCP")).changed() {
                        self.set_mcp_enabled(enabled);
                    }
                    let state = if self.mcp_ipc.is_some() { t!("Local MCP server is enabled") } else { t!("Local MCP server is disabled") };
                    ui.label(state);
                    ui.label(t!("{count} active MCP requests", count = self.mcp_connection_count()));
                    if self.mcp_pending.is_some() {
                        ui.label(t!("1 MCP request needs your approval"));
                    }
                    if let Some(project) = self.project.as_ref() {
                        ui.label(t!("Active project: {name}", name = project.name()));
                    } else {
                        ui.label(t!("Open a project to use project tools"));
                    }
                    ui.add_space(8.0);
                    ui.label(t!("Configure your MCP client to launch rustyteX with --mcp"));
                    ui.add(
                        egui::Label::new(
                            egui::RichText::new(r#"{"mcpServers":{"rustytex":{"command":"/absolute/path/to/rustytex","args":["--mcp"]}}}"#)
                                .monospace()
                                .small(),
                        )
                        .wrap(),
                    );
                    if ui.button(t!("Copy configuration")).clicked() {
                        ui.ctx()
                            .copy_text(r#"{"mcpServers":{"rustytex":{"command":"/absolute/path/to/rustytex","args":["--mcp"]}}}"#.into());
                    }
                    ui.label(t!("Replace the placeholder with your installed binary path. Configure each client separately."));
                    ui.label(t!("Edits and compilation always require approval in rustyteX."));
                });
            self.mcp_config_open = show_config;
        }

        let Some(pending) = self.mcp_pending.as_ref() else {
            return;
        };
        let id = pending.id;
        let mut approve = false;
        let mut reject = false;
        egui::Window::new(t!("Local MCP request"))
            .id(egui::Id::unique(("mcp-approval", id)))
            .collapsible(false)
            .resizable(true)
            .default_width(620.0)
            .show(ctx, |ui| {
                match &pending.kind {
                    ApprovalKind::Edit { path, preview, .. } => {
                        ui.heading(t!("Proposed edits from a local MCP client"));
                        ui.label(t!("File: {path}", path));
                        ui.separator();
                        egui::ScrollArea::vertical().max_height(380.0).show(ui, |ui| {
                            ui.add(egui::Label::new(egui::RichText::new(preview).monospace()).wrap());
                        });
                    }
                    ApprovalKind::Compile { .. } => {
                        ui.heading(t!("A local MCP client requested compilation"));
                        ui.label(t!("Compiling may run the TeX engine using this project's current settings."));
                    }
                }
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    approve = ui.button(t!("Approve")).clicked();
                    reject = ui.button(t!("Reject")).clicked();
                });
            });
        if approve {
            self.approve_mcp(ctx);
        } else if reject {
            self.reject_mcp();
        }
    }
}

fn edit_proposal(original: &str, edits: &[Edit]) -> Result<(String, String, usize), String> {
    if edits.is_empty() || edits.len() > MAX_EDITS {
        return Err("An edit batch must contain between 1 and 32 edits.".into());
    }
    let char_count = original.chars().count();
    let mut previous_start = None;
    let mut previous_end = 0;
    let mut replacement_chars = 0;
    for edit in edits {
        if edit.start_char > edit.end_char || edit.end_char > char_count {
            return Err("An edit contains an invalid character range.".into());
        }
        if previous_start.is_some_and(|start| edit.start_char < start)
            || edit.start_char < previous_end
            || previous_start == Some(edit.start_char)
        {
            return Err("Edits must be ordered and may not overlap or share an insertion point.".into());
        }
        previous_start = Some(edit.start_char);
        previous_end = edit.end_char;
        replacement_chars += edit.replacement.chars().count();
    }
    if replacement_chars > MAX_REPLACEMENT_CHARS {
        return Err("The proposed replacement text is too large.".into());
    }
    let mut proposed = original.to_owned();
    let mut preview = String::new();
    for edit in edits.iter().rev() {
        let start = checked_byte_at(&proposed, edit.start_char)?;
        let end = checked_byte_at(&proposed, edit.end_char)?;
        proposed.replace_range(start..end, &edit.replacement);
    }
    for edit in edits {
        let from = checked_byte_at(original, edit.start_char)?;
        let to = checked_byte_at(original, edit.end_char)?;
        let removed: String = original[from..to].chars().take(1200).collect();
        let replacement: String = edit.replacement.chars().take(1200).collect();
        preview.push_str(&format!("@@ characters {}..{} @@\n-{}\n+{}\n", edit.start_char, edit.end_char, removed, replacement));
    }
    let caret_after = edits[0].start_char + edits[0].replacement.chars().count();
    Ok((proposed, preview, caret_after))
}

fn spawn_mcp_work(reply: Sender<Result<Value, String>>, work: impl FnOnce() -> Result<Value, String> + Send + 'static) {
    let failed = reply.clone();
    if let Err(error) = std::thread::Builder::new().name("rustytex-mcp-read".into()).spawn(move || {
        let _ = reply.send(work());
    }) {
        let _ = failed.send(Err(format!("Could not start the MCP file worker: {error}")));
    }
}

fn list_files_snapshot(
    root: PathBuf,
    directory: Option<String>,
    candidates: Vec<(String, bool)>,
    generated_pdf: Option<String>,
    mut truncated: bool,
) -> Result<Value, String> {
    let prefix = match directory {
        Some(directory) if !directory.is_empty() => {
            let path = safe_path(&root, &directory, true)?;
            if !path.is_dir() {
                return Err("The requested project path is not a directory.".into());
            }
            Some(format!("{}/", directory.trim_end_matches('/')))
        }
        _ => None,
    };
    let mut files = candidates
        .into_iter()
        .filter(|(rel, _)| prefix.as_ref().is_none_or(|prefix| rel.starts_with(prefix)))
        .filter(|(rel, is_dir)| *is_dir || generated_pdf.as_deref() != Some(rel.as_str()))
        .filter(|(rel, is_dir)| safe_path(&root, rel, *is_dir).is_ok())
        .take(1001)
        .map(|(path, directory)| json!({"path": path, "directory": directory}))
        .collect::<Vec<_>>();
    if files.len() > 1000 {
        files.truncate(1000);
        truncated = true;
    }
    Ok(json!({"files": files, "truncated": truncated}))
}

fn validate_search(query: &str, files: &[String]) -> Result<(), String> {
    if query.is_empty() || query.chars().count() > 256 || query.contains('\0') {
        return Err("Search query must contain between 1 and 256 characters.".into());
    }
    if files.len() > 32 || files.iter().any(|file| validate_relative_path(file).is_err()) {
        return Err("Use at most 32 short, project-relative file filters.".into());
    }
    Ok(())
}

struct SearchSnapshot {
    root: PathBuf,
    files: Vec<String>,
    truncated: bool,
    active: Option<String>,
    active_text: String,
    query: String,
    case_sensitive: bool,
    filters: Vec<String>,
}

fn search_snapshot(snapshot: SearchSnapshot) -> Result<Value, String> {
    let SearchSnapshot { root, files, mut truncated, active, active_text, query, case_sensitive, filters } = snapshot;
    let mut results = Vec::new();
    let mut total_bytes = 0;
    for rel in files {
        if !filters.is_empty()
            && !filters
                .iter()
                .any(|filter| rel == *filter || rel.starts_with(&format!("{}/", filter.trim_end_matches('/'))) || rel.ends_with(filter))
        {
            continue;
        }
        let text = if active.as_deref() == Some(rel.as_str()) {
            active_text.clone()
        } else {
            let path = match safe_path(&root, &rel, false) {
                Ok(path) => path,
                Err(_) => continue,
            };
            let size = fs::metadata(&path).map_err(|_| "A project file could not be inspected.".to_owned())?.len();
            if size > project::LARGEST_SOURCE {
                truncated = true;
                continue;
            }
            match read_supported_text(&path) {
                Ok(value) => value["text"].as_str().unwrap_or_default().to_owned(),
                Err(_) => {
                    truncated = true;
                    continue;
                }
            }
        };
        if text.len() > MAX_SEARCH_BYTES.saturating_sub(total_bytes) {
            truncated = true;
            break;
        }
        total_bytes += text.len();
        for (line_index, line) in text.lines().enumerate() {
            if let Some(byte_column) = match_in_line(line, &query, case_sensitive) {
                results.push(json!({
                    "path": rel,
                    "line": line_index + 1,
                    "column": line[..byte_column].chars().count() + 1,
                    "text": line.chars().take(400).collect::<String>(),
                }));
                if results.len() == MAX_SEARCH_RESULTS {
                    return Ok(json!({"results": results, "truncated": true}));
                }
            }
        }
    }
    Ok(json!({"results": results, "truncated": truncated}))
}

fn safe_path(root: &Path, rel: &str, allow_directory: bool) -> Result<PathBuf, String> {
    let relative = validate_relative_path(rel)?;
    let root = fs::canonicalize(root).map_err(|_| "The open project folder is unavailable.".to_owned())?;
    let path = fs::canonicalize(root.join(relative)).map_err(|_| "The requested project path does not exist.".to_owned())?;
    if !path.starts_with(&root) {
        return Err("The path resolves outside the open project.".into());
    }
    let metadata = fs::metadata(&path).map_err(|_| "The requested project path is unavailable.".to_owned())?;
    if !metadata.is_file() && !(allow_directory && metadata.is_dir()) {
        return Err("The requested project path is not a supported file or directory.".into());
    }
    Ok(path)
}

fn validate_relative_path(rel: &str) -> Result<PathBuf, String> {
    if rel.is_empty() || rel.len() > 1024 || rel.contains('\0') || rel.contains('\\') || rel.contains(':') {
        return Err("Use a non-empty project-relative path with forward slashes.".into());
    }
    let relative = Path::new(rel);
    if relative.is_absolute() || relative.components().any(|component| !matches!(component, std::path::Component::Normal(_))) {
        return Err("The path must stay inside the open project.".into());
    }
    Ok(relative.to_path_buf())
}

fn redact_absolute_path_token(token: &str) -> String {
    let is_boundary = |prefix: &str| {
        prefix.is_empty()
            || prefix.chars().last().is_some_and(|character| matches!(character, '=' | ':' | '(' | '[' | '{' | '"' | '\'' | ',' | ';'))
    };
    let mut path_start = None;
    for (index, character) in token.char_indices() {
        let bytes = token.as_bytes();
        let drive_path = index + 2 < bytes.len()
            && bytes[index].is_ascii_alphabetic()
            && bytes[index + 1] == b':'
            && matches!(bytes[index + 2], b'/' | b'\\')
            && is_boundary(&token[..index]);
        let unc_path = character == '\\' && token[index..].starts_with("\\\\") && is_boundary(&token[..index]);
        let unix_path =
            character == '/' && is_boundary(&token[..index]) && !token[..index].ends_with("http:") && !token[..index].ends_with("https:");
        if drive_path || unc_path || unix_path {
            path_start = Some(index);
            break;
        }
    }
    let Some(path_start) = path_start else {
        return token.to_owned();
    };
    let path_end = token.trim_end_matches([')', ']', '}', ',', ';', '.', '"', '\'']).len();
    if path_end <= path_start {
        return token.to_owned();
    }
    format!("{}<path>{}", &token[..path_start], &token[path_end..])
}

fn read_supported_text(path: &Path) -> Result<Value, String> {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(project::LARGEST_SOURCE + 1).read_to_end(&mut bytes))
        .map_err(|_| "The requested project file could not be read.".to_owned())?;
    if bytes.len() as u64 > project::LARGEST_SOURCE {
        return Err("The requested file is too large for MCP access.".into());
    }
    let text = crate::help::decode(&bytes).0;
    if text.chars().any(|character| character == '\0' || (character.is_control() && !matches!(character, '\t' | '\n' | '\r'))) {
        return Err("The requested file appears to be binary.".into());
    }
    bounded_text_result(&text)
}

fn bounded_text_result(text: &str) -> Result<Value, String> {
    if text.len() > project::LARGEST_SOURCE as usize
        || text.chars().any(|character| character == '\0' || (character.is_control() && !matches!(character, '\t' | '\n' | '\r')))
    {
        return Err("The text is not available because it is binary or exceeds the MCP size limit.".into());
    }
    Ok(json!({"text": text}))
}

fn checked_byte_at(text: &str, chars: usize) -> Result<usize, String> {
    text.char_indices()
        .nth(chars)
        .map(|(byte, _)| byte)
        .or_else(|| (text.chars().count() == chars).then_some(text.len()))
        .ok_or_else(|| "An edit contains an out-of-range character offset.".into())
}

fn tail_chars(text: &str, limit: usize) -> String {
    let chars = text.chars().count();
    text.chars().skip(chars.saturating_sub(limit)).collect()
}

fn bounded_chars(text: &str, limit: usize) -> String {
    text.chars().take(limit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_character_offsets_handle_unicode_and_reject_out_of_range() {
        let source = "héllo 🌍";
        assert_eq!(checked_byte_at(source, 1).unwrap(), "h".len());
        assert_eq!(checked_byte_at(source, 6).unwrap(), "héllo ".len());
        assert!(checked_byte_at(source, 8).is_err());
    }

    #[test]
    fn project_paths_reject_platform_roots_traversal_and_symlink_escape() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-path");
        let outside = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-outside");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::create_dir(root.join("folder")).unwrap();
        fs::write(root.join("main.tex"), "safe").unwrap();
        fs::write(outside.join("secret.tex"), "private").unwrap();
        assert!(safe_path(&root, "../secret.tex", false).is_err());
        assert!(safe_path(&root, "/etc/passwd", false).is_err());
        assert!(safe_path(&root, "C:/secret.tex", false).is_err());
        assert!(safe_path(&root, "bad\0path.tex", false).is_err());
        assert!(safe_path(&root, "main.tex", false).is_ok());
        assert!(safe_path(&root, "folder", false).is_err());
        assert!(safe_path(&root, "folder", true).is_ok());
        assert!(validate_search("secret", &["../secret.tex".into()]).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.join("secret.tex"), root.join("escape.tex")).unwrap();
            assert!(safe_path(&root, "escape.tex", false).is_err());
        }
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
    }

    #[test]
    fn file_listing_confines_paths_and_reports_truncation() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-list");
        fs::create_dir_all(root.join("chapters")).unwrap();
        fs::write(root.join("main.tex"), "main").unwrap();
        fs::write(root.join("chapters/one.tex"), "chapter").unwrap();
        fs::write(root.join("chapters/one.pdf"), "generated").unwrap();
        let result = list_files_snapshot(
            root.clone(),
            Some("chapters".into()),
            vec![
                ("main.tex".into(), false),
                ("chapters".into(), true),
                ("chapters/one.tex".into(), false),
                ("chapters/one.pdf".into(), false),
            ],
            Some("chapters/one.pdf".into()),
            false,
        )
        .unwrap();
        assert_eq!(result["files"].as_array().unwrap().len(), 1);
        assert_eq!(result["files"][0]["path"], "chapters/one.tex");
        let truncated = list_files_snapshot(root.clone(), None, vec![("main.tex".into(), false); 1001], None, false).unwrap();
        assert_eq!(truncated["files"].as_array().unwrap().len(), 1000);
        assert_eq!(truncated["truncated"], true);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn absolute_log_paths_are_redacted_without_hiding_relative_paths() {
        assert_eq!(redact_absolute_path_token("(/home/alice/paper.tex)"), "(<path>)");
        assert_eq!(redact_absolute_path_token("C:\\Users\\Alice\\paper.tex:"), "<path>");
        assert_eq!(redact_absolute_path_token("file=/home/alice/paper.tex"), "file=<path>");
        assert_eq!(redact_absolute_path_token("error:/tmp/output.log"), "error:<path>");
        assert_eq!(redact_absolute_path_token("chapter/main.tex"), "chapter/main.tex");
        assert_eq!(redact_absolute_path_token("https://example.test/path"), "https://example.test/path");
    }

    #[test]
    fn batch_edits_are_unicode_safe_ordered_and_atomic() {
        let original = "a🌎bc";
        let changes =
            [Edit { start_char: 1, end_char: 2, replacement: "🌕".into() }, Edit { start_char: 3, end_char: 4, replacement: "!".into() }];
        let (edited, _, _) = edit_proposal(original, &changes).unwrap();
        assert_eq!(edited, "a🌕b!");
        assert!(edit_proposal(original, &[Edit { start_char: 0, end_char: 8, replacement: "bad".into() }]).is_err());
        assert!(edit_proposal(
            original,
            &[Edit { start_char: 1, end_char: 3, replacement: "x".into() }, Edit { start_char: 2, end_char: 4, replacement: "y".into() },],
        )
        .is_err());
        assert!(edit_proposal(
            original,
            &[Edit { start_char: 3, end_char: 4, replacement: "!".into() }, Edit { start_char: 1, end_char: 2, replacement: "🌕".into() },],
        )
        .is_err());
        assert!(checked_byte_at(original, 5).is_err());
    }

    #[test]
    fn searches_unsaved_text_with_character_columns_and_case_folding() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-search");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("main.tex"), "old disk value").unwrap();
        let result = search_snapshot(SearchSnapshot {
            root: root.clone(),
            files: vec!["main.tex".into()],
            truncated: false,
            active: Some("main.tex".into()),
            active_text: "é\né Straße".into(),
            query: "STRAßE".into(),
            case_sensitive: false,
            filters: Vec::new(),
        })
        .unwrap();
        assert_eq!(result["results"][0]["path"], "main.tex");
        assert_eq!(result["results"][0]["line"], 2);
        assert_eq!(result["results"][0]["column"], 3);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reads_the_active_unsaved_buffer_instead_of_the_disk_copy() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-unsaved-read");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("main.tex"), "saved text").unwrap();
        let ctx = egui::Context::default();
        let mut app = App::new(&ctx, Config { check_updates: false, ..Default::default() }, None);
        assert!(app.open_project(root.clone(), &ctx, false));
        app.project.as_mut().unwrap().buffer = "unsaved text".into();
        let (reply, result) = std::sync::mpsc::channel();
        app.handle_mcp(
            QueuedRequest {
                id: 4,
                request: AppRequest::ReadFile { path: "main.tex".into() },
                reply,
                cancelled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            },
            &ctx,
        );
        assert_eq!(result.recv().unwrap().unwrap()["text"], "unsaved text");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn approved_edit_updates_buffer_revision_dirty_state_and_egui_undo() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-edit");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("main.tex"), "one🌍two").unwrap();
        let ctx = egui::Context::default();
        let mut app = App::new(&ctx, Config { check_updates: false, live_preview: true, ..Default::default() }, None);
        assert!(app.open_project(root.clone(), &ctx, false));
        let revision = app.revision;
        let edits = [Edit { start_char: 3, end_char: 4, replacement: "🌕".into() }];
        assert!(app.prepare_edits("main.tex", revision + 1, &edits).is_err());
        assert!(app.prepare_edits("other.tex", revision, &edits).is_err());
        let (original, proposed, _, caret) = app.prepare_edits("main.tex", revision, &edits).unwrap();
        assert!(app.apply_approved_edit(&ctx, "main.tex", revision, caret, &original, proposed).is_ok());
        let project = app.project.as_ref().unwrap();
        assert_eq!(project.buffer, "one🌕two");
        assert!(project.dirty());
        assert_eq!(app.revision, revision + 1);
        assert!(app.recompile);
        assert_eq!(app.selection, Some(app.caret..app.caret));

        let state = TextEditState::load(&ctx, crate::editor::editor_id("main.tex")).unwrap();
        let mut undoer = state.undoer();
        let after = (CCursorRange::one(CCursor::new(app.caret)), project.buffer.clone());
        let before = undoer.undo(&after).unwrap().clone();
        assert_eq!(before.1, original);
        let redone = undoer.redo(&before).unwrap().clone();
        assert_eq!(redone.1, "one🌕two");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rejecting_or_cancelling_a_pending_edit_never_changes_text() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-cancel");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("main.tex"), "unchanged").unwrap();
        let ctx = egui::Context::default();
        let mut app = App::new(&ctx, Config { check_updates: false, ..Default::default() }, None);
        assert!(app.open_project(root.clone(), &ctx, false));
        let (tx, rx) = std::sync::mpsc::channel();
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        app.mcp_propose_edits(
            EditRequest {
                id: 7,
                path: "main.tex".into(),
                expected_revision: app.revision,
                edits: vec![Edit { start_char: 0, end_char: 9, replacement: "changed".into() }],
                reply: tx,
                cancelled: cancelled.clone(),
            },
            &ctx,
        );
        assert!(app.mcp_pending.is_some());
        cancelled.store(true, Ordering::Release);
        app.poll_mcp(&ctx);
        assert!(app.mcp_pending.is_none());
        assert_eq!(app.project.as_ref().unwrap().buffer, "unchanged");
        assert!(rx.recv().unwrap().is_err());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn compile_requests_return_a_job_before_approval_and_record_rejection() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-compile");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("main.tex"), "\\documentclass{article}\\begin{document}Hi\\end{document}").unwrap();
        let ctx = egui::Context::default();
        let mut app = App::new(&ctx, Config { check_updates: false, ..Default::default() }, None);
        assert!(app.open_project(root.clone(), &ctx, false));
        let (reply, result) = std::sync::mpsc::channel();
        app.mcp_propose_compile(9, reply, std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let started = result.recv().unwrap().unwrap();
        let job_id = started["job_id"].as_str().unwrap();
        assert_eq!(started["state"], "awaiting_approval");
        assert_eq!(app.mcp_compile_result(job_id).unwrap()["state"], "awaiting_approval");
        app.reject_mcp();
        let rejected = app.mcp_compile_result(job_id).unwrap();
        assert_eq!(rejected["state"], "rejected");
        assert_eq!(rejected["success"], false);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn compile_approval_is_rejected_if_the_open_project_changes() {
        let first = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-compile-first");
        let second = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-compile-second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        fs::write(first.join("main.tex"), "\\documentclass{article}\\begin{document}First\\end{document}").unwrap();
        fs::write(second.join("main.tex"), "\\documentclass{article}\\begin{document}Second\\end{document}").unwrap();
        let ctx = egui::Context::default();
        let mut app = App::new(&ctx, Config { check_updates: false, ..Default::default() }, None);
        assert!(app.open_project(first.clone(), &ctx, false));
        let (reply, result) = std::sync::mpsc::channel();
        app.mcp_propose_compile(10, reply, std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let job_id = result.recv().unwrap().unwrap()["job_id"].as_str().unwrap().to_owned();
        assert!(app.open_project(second.clone(), &ctx, false));
        app.approve_mcp(&ctx);
        let job = app.mcp_compile_result(&job_id).unwrap();
        assert_eq!(job["state"], "failed");
        assert_eq!(job["success"], false);
        assert!(job["log_excerpt"].as_str().unwrap().contains("project changed"));
        assert!(app.compile_rx.is_none());
        let _ = fs::remove_dir_all(first);
        let _ = fs::remove_dir_all(second);
    }

    #[test]
    fn binary_and_oversized_text_files_are_rejected() {
        let root = crate::project::unique_dir(&std::env::temp_dir(), "rustytex-mcp-content");
        fs::create_dir_all(&root).unwrap();
        let binary = root.join("binary.tex");
        fs::write(&binary, b"bad\0data").unwrap();
        assert!(read_supported_text(&binary).is_err());
        let large = root.join("large.tex");
        fs::write(&large, vec![b'x'; project::LARGEST_SOURCE as usize + 1]).unwrap();
        assert!(read_supported_text(&large).is_err());
        let _ = fs::remove_dir_all(root);
    }
}
