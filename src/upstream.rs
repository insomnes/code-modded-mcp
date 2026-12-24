use std::{
    collections::{BTreeMap, BTreeSet},
    env, io,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use rmcp::{
    ClientHandler, ServiceExt,
    model::{
        CallToolRequestParams, CallToolResult, ClientConfig, ListToolsResult,
        PaginatedRequestParams, ProtocolVersion, SubscriptionFilter, Tool,
    },
    service::{
        NotificationContext, RoleClient, RunningService, RxJsonRpcMessage, TxJsonRpcMessage,
    },
    transport::{
        TokioChildProcess, Transport,
        streamable_http_client::{
            StreamableHttpClient, StreamableHttpClientTransport,
            StreamableHttpClientTransportConfig,
        },
    },
};
use serde::Deserialize;
use tokio::{process::Command, time::timeout};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};

use crate::{
    codex::CodexAppServer,
    config::{Profile, UpstreamConfig},
    oauth,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CATALOG_PAGES: usize = 64;
const MAX_HTTP_FRAME: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Read,
    Write,
}

impl Access {
    fn allows(self, required: Self) -> bool {
        self == Self::Write || required == Self::Read
    }
}

#[derive(Clone)]
pub struct Catalog {
    tools: Arc<BTreeMap<String, CatalogTool>>,
    pub changed: CancellationToken,
}

struct CatalogTool {
    tool: Tool,
    access: Access,
}

impl Catalog {
    pub fn permits(&self, access: Access, name: &str) -> bool {
        !self.changed.is_cancelled()
            && self
                .tools
                .get(name)
                .is_some_and(|entry| access.allows(entry.access))
    }

    pub fn visible(&self, access: Access) -> impl Iterator<Item = &Tool> {
        self.tools
            .values()
            .filter(move |entry| access.allows(entry.access))
            .map(|entry| &entry.tool)
    }

    pub fn has_writes(&self) -> bool {
        self.tools
            .values()
            .any(|entry| entry.access == Access::Write)
    }
}

pub struct UpstreamClient {
    changed: CancellationToken,
}

impl ClientHandler for UpstreamClient {
    fn get_info(&self) -> ClientConfig {
        // Direct upstreams use initialize. Newer revisions use server/discover.
        let mut config = ClientConfig::default();
        config.protocol_version = ProtocolVersion::LATEST_WITH_INITIALIZE;
        config
    }

    async fn on_tool_list_changed(&self, _: NotificationContext<RoleClient>) {
        self.changed.cancel();
    }
}

#[derive(Clone)]
pub enum Upstream {
    Mcp(Arc<RunningService<RoleClient, UpstreamClient>>),
    Codex(Arc<CodexAppServer>),
}

impl Upstream {
    pub async fn call_tool(&self, params: CallToolRequestParams) -> Result<CallToolResult> {
        match self {
            Self::Mcp(service) => Ok(service.peer().call_tool(params).await?),
            Self::Codex(codex) => codex.call_tool(params).await,
        }
    }

    async fn list_tools(&self, params: Option<PaginatedRequestParams>) -> Result<ListToolsResult> {
        match self {
            Self::Mcp(service) => Ok(service.peer().list_tools(params).await?),
            Self::Codex(codex) => Ok(ListToolsResult::with_all_items(codex.tools().to_vec())),
        }
    }
}

pub async fn connect(
    profile: &Profile,
    children: &TaskTrackerToken,
) -> Result<(Upstream, Catalog)> {
    let changed = CancellationToken::new();
    let upstream = if let UpstreamConfig::CodexAppServer {
        server,
        command,
        pass_env,
    } = &profile.upstream
    {
        let command = upstream_command(command.as_deref().unwrap_or("codex"), pass_env)?;
        let codex = timeout(
            STARTUP_TIMEOUT,
            CodexAppServer::connect(command, server, changed.clone(), children.clone()),
        )
        .await
        .context("Codex App Server initialization timed out")??;
        Upstream::Codex(Arc::new(codex))
    } else {
        Upstream::Mcp(Arc::new(
            connect_mcp(profile, changed.clone(), children).await?,
        ))
    };
    let tools = timeout(
        STARTUP_TIMEOUT,
        read_catalog(&upstream, &profile.allowlist, &profile.write_allowlist),
    )
    .await
    .context("Upstream tool discovery timed out")??;
    ensure!(
        !changed.is_cancelled(),
        "Upstream tool catalog changed during discovery"
    );
    Ok((
        upstream,
        Catalog {
            tools: Arc::new(tools),
            changed,
        },
    ))
}

fn upstream_command(command: &str, pass_env: &[String]) -> Result<Command> {
    let mut child = Command::new(command);
    child.env_clear();
    if let Some(path) = env::var_os("PATH") {
        child.env("PATH", path);
    }
    for key in pass_env {
        let value = env::var_os(key)
            .with_context(|| format!("Missing upstream environment variable {key}"))?;
        child.env(key, value);
    }
    Ok(child)
}

async fn connect_mcp(
    profile: &Profile,
    changed: CancellationToken,
    children: &TaskTrackerToken,
) -> Result<RunningService<RoleClient, UpstreamClient>> {
    let client = UpstreamClient {
        changed: changed.clone(),
    };
    let service = match &profile.upstream {
        UpstreamConfig::Stdio {
            command,
            args,
            pass_env,
        } => {
            let mut child = upstream_command(command, pass_env)?;
            child.args(args);
            let process = TokioChildProcess::new(child).context("Cannot start upstream command")?;
            let transport = StdioTransport {
                process: Some(process),
                children: children.clone(),
            };
            timeout(STARTUP_TIMEOUT, client.serve(transport))
                .await
                .context("Upstream stdio initialize timed out")?
                .map_err(|_| anyhow::anyhow!("Upstream stdio initialize failed"))?
        }
        UpstreamConfig::StreamableHttp {
            url,
            bearer_token_env,
            oauth: oauth_config,
        } => {
            let uri =
                reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("Invalid upstream URL"))?;
            ensure!(
                matches!(uri.scheme(), "http" | "https")
                    && uri.host().is_some()
                    && uri.username().is_empty()
                    && uri.password().is_none()
                    && uri.fragment().is_none(),
                "The upstream URL must use HTTP(S) without user information or a fragment"
            );
            let mut config = StreamableHttpClientTransportConfig::with_uri(uri.as_str())
                .max_sse_event_size(MAX_HTTP_FRAME)
                .max_json_response_size(MAX_HTTP_FRAME)
                .reinit_on_expired_session(false);
            if let Some(settings) = oauth_config {
                let http = timeout(STARTUP_TIMEOUT, oauth::connect(url, settings))
                    .await
                    .context("Upstream OAuth initialization timed out")??;
                serve_http(client, http, config).await?
            } else {
                if let Some(key) = bearer_token_env {
                    let token = env::var(key).with_context(|| {
                        format!("Missing or invalid bearer token variable {key}")
                    })?;
                    ensure!(!token.is_empty(), "The upstream bearer token is empty");
                    config = config.auth_header(token);
                }
                let mut http = reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(STARTUP_TIMEOUT);
                if !profile.write_allowlist.is_empty() {
                    http = http.retry(reqwest::retry::never());
                }
                let http = http
                    .build()
                    .context("Cannot build the upstream HTTP client")?;
                serve_http(client, http, config).await?
            }
        }
        UpstreamConfig::CodexAppServer { .. } => unreachable!("Codex uses its own transport"),
    };

    // Newer MCP sessions carry change notifications on a subscription.
    let peer = service.peer();
    if peer.peer_info().is_some_and(|info| {
        info.protocol_version >= ProtocolVersion::V_2026_07_28
            && info
                .capabilities
                .tools
                .as_ref()
                .is_some_and(|tools| tools.list_changed == Some(true))
    }) {
        let filter = SubscriptionFilter::builder().tools_list_changed().build();
        let mut watch = timeout(STARTUP_TIMEOUT, peer.listen(filter))
            .await
            .context("Upstream tool-change subscription timed out")?
            .map_err(|_| anyhow::anyhow!("Upstream tool-change subscription failed"))?;
        ensure!(
            watch.acknowledged().tools_list_changed == Some(true),
            "Upstream did not acknowledge tool changes"
        );
        let changed = changed.clone();
        tokio::spawn(async move {
            // A change or the loss of the subscription invalidates this snapshot.
            let _ = watch.next().await;
            changed.cancel();
        });
    }
    Ok(service)
}

async fn serve_http(
    client: UpstreamClient,
    http: impl StreamableHttpClient,
    config: StreamableHttpClientTransportConfig,
) -> Result<RunningService<RoleClient, UpstreamClient>> {
    let transport = StreamableHttpClientTransport::with_client(http, config);
    timeout(STARTUP_TIMEOUT, client.serve(transport))
        .await
        .context("Upstream HTTP initialize timed out")?
        .map_err(|_| anyhow::anyhow!("Upstream HTTP initialize failed"))
}

struct StdioTransport {
    process: Option<TokioChildProcess>,
    children: TaskTrackerToken,
}

impl Transport<RoleClient> for StdioTransport {
    type Error = io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = io::Result<()>> + Send + 'static {
        self.process
            .as_mut()
            .expect("open stdio transport")
            .send(item)
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.process.as_mut()?.receive().await
    }

    async fn close(&mut self) -> io::Result<()> {
        if let Some(process) = &mut self.process {
            process.graceful_shutdown().await?;
            self.process = None;
        }
        Ok(())
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        // A cancelled initialize can drop the transport before rmcp calls close.
        if let Some(mut process) = self.process.take() {
            self.children.task_tracker().spawn(async move {
                let _ = process.graceful_shutdown().await;
            });
        }
    }
}

async fn read_catalog(
    upstream: &Upstream,
    allowlist: &BTreeSet<String>,
    write_allowlist: &BTreeSet<String>,
) -> Result<BTreeMap<String, CatalogTool>> {
    let mut tools = BTreeMap::new();
    let mut seen_names = BTreeSet::new();
    let mut seen_cursors = BTreeSet::new();
    let mut params = None;

    for _ in 0..MAX_CATALOG_PAGES {
        let page = upstream
            .list_tools(params)
            .await
            .map_err(|_| anyhow::anyhow!("Upstream tools/list failed"))?;
        for tool in page.tools {
            let access = if write_allowlist.contains(tool.name.as_ref()) {
                Access::Write
            } else if allowlist.contains(tool.name.as_ref()) {
                Access::Read
            } else {
                continue;
            };
            ensure!(
                seen_names.insert(tool.name.to_string()),
                "Duplicate allowlisted upstream tool name"
            );
            let declares_write = tool.annotations.as_ref().is_some_and(|a| {
                a.read_only_hint == Some(false) || a.destructive_hint == Some(true)
            });
            if access == Access::Write || !declares_write {
                tools.insert(tool.name.to_string(), CatalogTool { tool, access });
            }
        }

        let Some(cursor) = page.next_cursor else {
            return Ok(tools);
        };
        ensure!(
            seen_cursors.insert(cursor.clone()),
            "Repeated upstream tools/list cursor"
        );
        params = Some(PaginatedRequestParams::default().with_cursor(Some(cursor)));
    }

    bail!("Upstream tools/list exceeded {MAX_CATALOG_PAGES} pages")
}
