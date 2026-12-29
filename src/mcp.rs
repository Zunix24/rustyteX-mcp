// MCP stdio server. All project operations are delegated to the running GUI over local IPC.

use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::{tool, tool_router, ErrorData, ServiceExt};
use serde::Deserialize;
use serde_json::Value;
use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;

use crate::mcp_ipc::{self, AppRequest};

const MAX_OUTSTANDING_CALLS: usize = 16;
static MCP_CALLS: OnceLock<Arc<Semaphore>> = OnceLock::new();

#[derive(Clone)]
struct RustyTex;

#[derive(Deserialize, rmcp::schemars::JsonSchema)]
struct ListFilesParams {
    directory: Option<String>,
}

#[derive(Deserialize, rmcp::schemars::JsonSchema)]
struct PathParams {
    path: String,
}

#[derive(Deserialize, rmcp::schemars::JsonSchema)]
struct SearchParams {
    query: String,
    case_sensitive: Option<bool>,
    files: Option<Vec<String>>,
}

#[derive(Deserialize, rmcp::schemars::JsonSchema)]
struct ProposeEditsParams {
    path: String,
    expected_revision: u64,
    edits: Vec<mcp_ipc::Edit>,
}

#[derive(Deserialize, rmcp::schemars::JsonSchema)]
struct JobParams {
    job_id: String,
}

#[tool_router(server_handler)]
impl RustyTex {
    #[tool(description = "Return the local GUI connection, open project, active path, dirty state, and document revision.")]
    async fn get_status(&self) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::GetStatus).await
    }

    #[tool(description = "List project-relative files and directories. Hidden and generated files are excluded.")]
    async fn list_files(&self, Parameters(params): Parameters<ListFilesParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::ListFiles { directory: params.directory }).await
    }

    #[tool(description = "Read a supported project text file. The active document includes unsaved editor contents.")]
    async fn read_file(&self, Parameters(params): Parameters<PathParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::ReadFile { path: params.path }).await
    }

    #[tool(description = "Search supported text files in the open project, including unsaved active document text.")]
    async fn search_project(&self, Parameters(params): Parameters<SearchParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::SearchProject {
            query: params.query,
            case_sensitive: params.case_sensitive.unwrap_or(false),
            files: params.files.unwrap_or_default(),
        })
        .await
    }

    #[tool(description = "Return the full active editor buffer, relative path, dirty state, and revision.")]
    async fn get_active_document(&self) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::GetActiveDocument).await
    }

    #[tool(description = "Return the active editor selection, character range, path, and revision.")]
    async fn get_selection(&self) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::GetSelection).await
    }

    #[tool(description = "Select a project-relative text file in the GUI, respecting the app's save checks.")]
    async fn open_file(&self, Parameters(params): Parameters<PathParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::OpenFile { path: params.path }).await
    }

    #[tool(description = "Propose version-checked character-range edits to the active editor. The user must approve them in the GUI.")]
    async fn propose_edits(&self, Parameters(params): Parameters<ProposeEditsParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::ProposeEdits { path: params.path, expected_revision: params.expected_revision, edits: params.edits }).await
    }

    #[tool(description = "Ask the user to approve a project compilation through rustyteX's existing compiler path.")]
    async fn compile_project(&self) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::CompileProject).await
    }

    #[tool(description = "Poll a rustyteX compile job for completion, diagnostics, and a bounded log excerpt.")]
    async fn get_compile_result(&self, Parameters(params): Parameters<JobParams>) -> Result<Json<Value>, ErrorData> {
        invoke(AppRequest::GetCompileResult { job_id: params.job_id }).await
    }
}

async fn invoke(request: AppRequest) -> Result<Json<Value>, ErrorData> {
    let permit = MCP_CALLS
        .get_or_init(|| Arc::new(Semaphore::new(MAX_OUTSTANDING_CALLS)))
        .clone()
        .try_acquire_owned()
        .map_err(|_| ErrorData::internal_error("Too many MCP requests are already in progress.", None))?;
    let cancellation = Arc::new(mcp_ipc::RequestCancellation::default());
    let cancel_on_drop = CancelRequestOnDrop(cancellation.clone());
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        mcp_ipc::request_gui_cancellable(request, cancellation)
    })
    .await
    .map_err(|error| ErrorData::internal_error(format!("MCP IPC worker failed: {error}"), None))?
    .map_err(|error| ErrorData::internal_error(error, None))?;
    drop(cancel_on_drop);
    Ok(Json(result))
}

struct CancelRequestOnDrop(Arc<mcp_ipc::RequestCancellation>);

impl Drop for CancelRequestOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub fn run_stdio() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async {
        let service = RustyTex.serve(rmcp::transport::stdio_pipes()).await?;
        service.waiting().await?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn protocol_initializes_lists_tools_and_rejects_invalid_arguments() {
        let (server_io, client_io) = tokio::io::duplex(16 * 1024);
        let server_task = tokio::spawn(async move {
            let running = RustyTex.serve(server_io).await.expect("server should initialize");
            let _ = running.waiting().await;
        });
        let (reader, mut writer) = tokio::io::split(client_io);
        let mut reader = BufReader::new(reader);

        writer
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-11-25\",\"capabilities\":{},\"clientInfo\":{\"name\":\"test-client\",\"version\":\"1\"}}}\n",
            )
            .await
            .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        let initialized: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(initialized["id"], 1);
        assert!(initialized["result"]["serverInfo"]["name"].is_string());

        writer.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n").await.unwrap();
        writer.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n").await.unwrap();
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let listed: Value = serde_json::from_str(&line).unwrap();
        let names = listed["result"]["tools"].as_array().unwrap().iter().map(|tool| tool["name"].as_str().unwrap()).collect::<Vec<_>>();
        for expected in [
            "get_status",
            "list_files",
            "read_file",
            "search_project",
            "get_active_document",
            "get_selection",
            "open_file",
            "propose_edits",
            "compile_project",
            "get_compile_result",
        ] {
            assert!(names.contains(&expected), "missing MCP tool: {expected}");
        }

        writer
            .write_all(
                format!("{}\n", json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"read_file","arguments":{}}}))
                    .as_bytes(),
            )
            .await
            .unwrap();
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let invalid: Value = serde_json::from_str(&line).unwrap();
        assert!(invalid.get("error").is_some() || invalid["result"]["isError"] == true);

        drop(writer);
        drop(reader);
        tokio::time::timeout(std::time::Duration::from_secs(2), server_task).await.unwrap().unwrap();
    }
}
