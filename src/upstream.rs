use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use rmcp::{
    ClientHandler, ServiceExt,
    model::{PaginatedRequestParams, ProtocolVersion, SubscriptionFilter, Tool},
    service::{NotificationContext, Peer, RoleClient, RunningService},
    transport::{
        TokioChildProcess,
        streamable_http_client::{
            StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
        },
    },
};
use serde::Deserialize;
use tokio::{process::Command, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::config::{Profile, UpstreamConfig};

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
    async fn on_tool_list_changed(&self, _: NotificationContext<RoleClient>) {
        self.changed.cancel();
    }
}

pub async fn connect(
    profile: &Profile,
) -> Result<(RunningService<RoleClient, UpstreamClient>, Catalog)> {
    let changed = CancellationToken::new();
    let client = UpstreamClient {
        changed: changed.clone(),
    };
    let service = match &profile.upstream {
        UpstreamConfig::Stdio {
            command,
            args,
            pass_env,
        } => {
            let mut child = Command::new(command);
            child.args(args).env_clear();
            if let Some(path) = env::var_os("PATH") {
                child.env("PATH", path);
            }
            for key in pass_env {
                let value = env::var_os(key)
                    .with_context(|| format!("Missing upstream environment variable {key}"))?;
                child.env(key, value);
            }
            let transport =
                TokioChildProcess::new(child).context("Cannot start upstream command")?;
            timeout(STARTUP_TIMEOUT, client.serve(transport))
                .await
                .context("Upstream stdio initialize timed out")?
                .map_err(|_| anyhow::anyhow!("Upstream stdio initialize failed"))?
        }
        UpstreamConfig::StreamableHttp {
            url,
            bearer_token_env,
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
            if let Some(key) = bearer_token_env {
                let token = env::var(key)
                    .with_context(|| format!("Missing or invalid bearer token variable {key}"))?;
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
            let transport = StreamableHttpClientTransport::with_client(http, config);
            timeout(STARTUP_TIMEOUT, client.serve(transport))
                .await
                .context("Upstream HTTP initialize timed out")?
                .map_err(|_| anyhow::anyhow!("Upstream HTTP initialize failed"))?
        }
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
    let tools = timeout(
        STARTUP_TIMEOUT,
        read_catalog(service.peer(), &profile.allowlist, &profile.write_allowlist),
    )
    .await
    .context("Upstream tool discovery timed out")??;
    ensure!(
        !changed.is_cancelled(),
        "Upstream tool list changed during discovery"
    );
    Ok((
        service,
        Catalog {
            tools: Arc::new(tools),
            changed,
        },
    ))
}

async fn read_catalog(
    peer: &Peer<RoleClient>,
    allowlist: &BTreeSet<String>,
    write_allowlist: &BTreeSet<String>,
) -> Result<BTreeMap<String, CatalogTool>> {
    let mut tools = BTreeMap::new();
    let mut seen_names = BTreeSet::new();
    let mut seen_cursors = BTreeSet::new();
    let mut params = None;

    for _ in 0..MAX_CATALOG_PAGES {
        let page = peer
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
