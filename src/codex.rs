use std::{collections::BTreeMap, env, process::Stdio};

use anyhow::{Context, Result, bail, ensure};
use rmcp::model::{CallToolRequestParams, CallToolResult, ServerCapabilities, Tool};
use serde::{
    Deserialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json, value::RawValue};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};

const MAX_FRAME_BYTES: u64 = 8 * 1024 * 1024;

pub struct CodexAppServer {
    server: String,
    thread: String,
    tools: Vec<Tool>,
    recheck_catalog: bool,
    session: Mutex<Option<AppServer>>,
}

struct AppServer {
    child: Option<Child>,
    children: TaskTrackerToken,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    request_id: u64,
    changed: CancellationToken,
}

impl Drop for AppServer {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            self.children.task_tracker().spawn(async move {
                let _ = child.wait().await;
            });
        }
        self.changed.cancel();
    }
}

#[derive(Deserialize)]
struct Frame<'a> {
    id: Option<Value>,
    method: Option<IgnoredAny>,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    error: Option<IgnoredAny>,
}

enum Reply<T> {
    Result(T),
    Error,
}

impl<T> Reply<T> {
    fn into_result(self, method: &str) -> Result<T> {
        match self {
            Self::Result(value) => Ok(value),
            Self::Error => bail!("Codex App Server rejected {method}"),
        }
    }
}

#[derive(Deserialize)]
struct ConfigRead {
    config: AppConfig,
}

#[derive(Deserialize)]
struct AppConfig {
    #[serde(default)]
    mcp_servers: BTreeMap<String, RegisteredServer>,
}

#[derive(Deserialize)]
struct RegisteredServer {
    url: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct ThreadStart {
    thread: Thread,
}

#[derive(Deserialize)]
struct Thread {
    id: String,
}

#[derive(Deserialize)]
struct StatusPage {
    data: Vec<ServerStatus>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerStatus {
    name: String,
    tools: BTreeMap<String, Tool>,
    tools_error: Option<IgnoredAny>,
    server_capabilities: Option<ServerCapabilities>,
}

impl AppServer {
    fn spawn(
        mut command: Command,
        changed: CancellationToken,
        children: TaskTrackerToken,
    ) -> Result<Self> {
        let mut child = command
            .args([
                "app-server",
                "--stdio",
                "--disable",
                "apps",
                "--disable",
                "plugins",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .context("Cannot start Codex App Server")?;
        let stdin = child
            .stdin
            .take()
            .context("Missing Codex App Server stdin")?;
        let stdout = child
            .stdout
            .take()
            .context("Missing Codex App Server stdout")?;
        Ok(Self {
            child: Some(child),
            children,
            stdin,
            stdout: BufReader::new(stdout),
            request_id: 0,
            changed,
        })
    }

    async fn send(&mut self, message: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(message)?;
        bytes.push(b'\n');
        self.stdin
            .write_all(&bytes)
            .await
            .context("Cannot send a request to Codex App Server")?;
        self.stdin.flush().await?;
        Ok(())
    }

    async fn rpc<T: DeserializeOwned>(&mut self, method: &str, params: Value) -> Result<Reply<T>> {
        self.request_id += 1;
        let id = self.request_id;
        self.send(&json!({
            "jsonrpc": "2.0", "id": id, "method": method, "params": params,
        }))
        .await?;
        loop {
            let mut line = Vec::new();
            (&mut self.stdout)
                .take(MAX_FRAME_BYTES + 1)
                .read_until(b'\n', &mut line)
                .await
                .context("Cannot read a response from Codex App Server")?;
            ensure!(!line.is_empty(), "Codex App Server closed its connection");
            ensure!(
                line.len() as u64 <= MAX_FRAME_BYTES && line.ends_with(b"\n"),
                "Invalid or oversized Codex App Server frame"
            );
            let frame: Frame<'_> = serde_json::from_slice(&line)
                .map_err(|_| anyhow::anyhow!("Invalid Codex App Server frame"))?;
            if frame.method.is_some() {
                if let Some(request_id) = frame.id {
                    self.send(&json!({
                        "jsonrpc": "2.0", "id": request_id,
                        "error": {"code": -32601, "message": "Interactive requests are unavailable"},
                    }))
                    .await?;
                }
                continue;
            }
            ensure!(
                frame.id.as_ref().and_then(Value::as_u64) == Some(id),
                "Unmatched Codex App Server response"
            );
            if frame.error.is_some() {
                return Ok(Reply::Error);
            }
            let result = frame.result.context("Missing Codex App Server result")?;
            let value = serde_json::from_str(result.get())
                .map_err(|_| anyhow::anyhow!("Invalid Codex App Server response to {method}"))?;
            return Ok(Reply::Result(value));
        }
    }

    async fn status(&mut self, server: &str, thread: &str) -> Result<ServerStatus> {
        let mut page: StatusPage = self
            .rpc(
                "mcpServerStatus/list",
                json!({"serverName": server, "threadId": thread, "detail": "toolsAndAuthOnly"}),
            )
            .await?
            .into_result("mcpServerStatus/list")?;
        ensure!(
            page.data.len() == 1,
            "Codex did not return the selected MCP server"
        );
        let status = page.data.pop().context("Missing Codex MCP server")?;
        ensure!(
            status.name == server,
            "Codex returned a different MCP server"
        );
        ensure!(
            status.tools_error.is_none(),
            "Codex MCP tool discovery failed"
        );
        ensure!(
            status.server_capabilities.is_some(),
            "Codex MCP server failed to initialize or this App Server omits capability status"
        );
        Ok(status)
    }
}

impl CodexAppServer {
    pub async fn connect(
        command: Command,
        server: &str,
        changed: CancellationToken,
        children: TaskTrackerToken,
    ) -> Result<Self> {
        let mut child = AppServer::spawn(command, changed, children)?;
        child
            .rpc::<IgnoredAny>(
                "initialize",
                json!({
                    "clientInfo": {"name": "code_modded_mcp", "version": env!("CARGO_PKG_VERSION")},
                }),
            )
            .await?
            .into_result("initialize")?;
        child
            .send(&json!({"jsonrpc": "2.0", "method": "initialized"}))
            .await?;
        let cwd = env::current_dir().context("Cannot resolve the Codex working directory")?;
        let cwd = cwd
            .to_str()
            .context("Codex working directory is not UTF-8")?;
        let config: ConfigRead = child
            .rpc("config/read", json!({"cwd": cwd, "includeLayers": false}))
            .await?
            .into_result("config/read")?;
        let registered = config
            .config
            .mcp_servers
            .get(server)
            .context("MCP server is missing from Codex configuration")?;
        ensure!(
            registered.url.is_some(),
            "Codex App Server upstream requires a registered HTTP MCP server"
        );

        // Codex merges config tables. Disable each other registration explicitly.
        let mut overrides = BTreeMap::new();
        for name in config.config.mcp_servers.keys() {
            ensure!(
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-'),
                "Codex configuration has an unsupported MCP server name"
            );
            overrides.insert(format!("mcp_servers.{name}.enabled"), name == server);
        }
        let started: ThreadStart = child
            .rpc(
                "thread/start",
                json!({
                    "cwd": cwd, "ephemeral": true, "sandbox": "read-only", "config": overrides,
                }),
            )
            .await?
            .into_result("thread/start")?;
        ensure!(
            !started.thread.id.is_empty(),
            "Codex returned an empty thread ID"
        );
        let thread = started.thread.id;
        let status = child.status(server, &thread).await?;
        let recheck_catalog = status
            .server_capabilities
            .and_then(|capabilities| capabilities.tools)
            .is_some_and(|capability| capability.list_changed == Some(true));
        for (name, tool) in &status.tools {
            ensure!(*name == tool.name, "Inconsistent Codex MCP tool name");
        }
        Ok(Self {
            server: server.to_owned(),
            thread,
            tools: status.tools.into_values().collect(),
            recheck_catalog,
            session: Mutex::new(Some(child)),
        })
    }

    pub fn tools(&self) -> &[Tool] {
        &self.tools
    }

    pub async fn call_tool(&self, params: CallToolRequestParams) -> Result<CallToolResult> {
        let mut session = self.session.lock().await;
        // A dropped request future owns and terminates its App Server process.
        let mut child = session
            .take()
            .context("Codex App Server connection closed")?;
        if self.recheck_catalog {
            let tools = child.status(&self.server, &self.thread).await?.tools;
            ensure!(
                self.tools.iter().eq(tools.values()),
                "Codex MCP tool catalog changed"
            );
        }
        let reply = child
            .rpc(
                "mcpServer/tool/call",
                json!({
                    "threadId": self.thread,
                    "server": self.server,
                    "tool": params.name,
                    "arguments": params.arguments.unwrap_or_default(),
                }),
            )
            .await?;
        *session = Some(child);
        reply.into_result("mcpServer/tool/call")
    }
}
