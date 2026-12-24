use std::{sync::Arc, time::Instant};

use anyhow::{Result, bail, ensure};
use rmcp::{
    ErrorData, ServerHandler,
    model::{
        CallToolRequestMethod, CallToolRequestParams, CallToolResponse, CallToolResult,
        ContentBlock, JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities,
        ServerConfig, Tool, ToolAnnotations,
    },
    service::{RequestContext, RoleServer},
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{OnceCell, Semaphore};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};

use crate::{
    config::Profile,
    guest::{Execution, Guest, RESULT_BYTES, SCRIPT_BYTES, encode_bounded},
    upstream::{self, Access, Catalog, Upstream},
};

const MAX_CONCURRENT_SCRIPTS: usize = 4;

pub struct Adapter {
    profile: Profile,
    // Keep shutdown open while a handler can still start an owned upstream.
    children: TaskTrackerToken,
    connection: OnceCell<(Upstream, Catalog)>,
    advertise_write: bool,
    guest: Guest,
    slots: Arc<Semaphore>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Search {
    query: String,
    scope: Access,
    offset: usize,
    limit: usize,
}

impl Default for Search {
    fn default() -> Self {
        Self {
            query: String::new(),
            scope: Access::Read,
            offset: 0,
            limit: 20,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Script {
    code: String,
}

impl Adapter {
    pub async fn new(guest: Guest, profile: Profile, children: TaskTrackerToken) -> Result<Self> {
        let (connection, advertise_write) = if profile.lazy_upstream {
            (None, !profile.write_allowlist.is_empty())
        } else {
            let (upstream, catalog) = upstream::connect(&profile, &children).await?;
            let advertise_write = catalog.has_writes();
            (Some((upstream, catalog)), advertise_write)
        };
        Ok(Self {
            profile,
            children,
            connection: OnceCell::new_with(connection),
            advertise_write,
            guest,
            slots: Arc::new(Semaphore::new(MAX_CONCURRENT_SCRIPTS)),
        })
    }

    async fn connection(&self, cancelled: &CancellationToken) -> Result<&(Upstream, Catalog)> {
        tokio::select! {
            biased;
            _ = cancelled.cancelled() => bail!("Request cancelled"),
            connection = self.connection.get_or_try_init(|| upstream::connect(&self.profile, &self.children)) => connection,
        }
    }

    async fn search(
        &self,
        args: JsonObject,
        cancelled: CancellationToken,
    ) -> Result<CallToolResult> {
        let args: Search = serde_json::from_value(args.into())?;
        ensure!(
            (1..=50).contains(&args.limit),
            "Search limit must be between 1 and 50"
        );
        let (_, catalog) = self.connection(&cancelled).await?;
        ensure!(
            !catalog.changed.is_cancelled(),
            "Upstream tool catalog is unavailable. Restart the adapter."
        );
        ensure!(
            args.scope == Access::Read || catalog.has_writes(),
            "No write tools are enabled for this profile"
        );
        let query = args.query.to_lowercase();
        let matches: Vec<_> = catalog
            .visible(args.scope)
            .filter(|tool| {
                tool.name.to_lowercase().contains(&query)
                    || tool
                        .description
                        .as_ref()
                        .is_some_and(|desc| desc.to_lowercase().contains(&query))
            })
            .collect();
        let total = matches.len();
        let tools: Vec<_> = matches
            .into_iter()
            .skip(args.offset)
            .take(args.limit)
            .collect();
        let next = args.offset.saturating_add(tools.len());
        let result = json!({
            "tools": tools,
            "total": total,
            "nextOffset": (next < total).then_some(next),
        });
        ensure!(
            encode_bounded(&result, RESULT_BYTES).is_ok(),
            "Tool definitions exceed 64 KiB. Narrow the query or reduce the limit."
        );
        Ok(CallToolResult::structured(result))
    }

    async fn run_script(
        &self,
        access: Access,
        args: JsonObject,
        cancelled: CancellationToken,
    ) -> Result<CallToolResult> {
        let request: Script = serde_json::from_value(args.into())?;
        ensure!(request.code.len() <= SCRIPT_BYTES, "Script exceeds 64 KiB");
        let (upstream, catalog) = self.connection(&cancelled).await?;
        ensure!(
            !catalog.changed.is_cancelled(),
            "Upstream tool catalog is unavailable. Restart the adapter."
        );
        ensure!(
            access == Access::Read || catalog.has_writes(),
            "No write tools are enabled for this profile"
        );
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| anyhow::anyhow!("All script slots are busy"))?;
        let guest = self.guest.clone();
        let deadline = Instant::now() + self.profile.script_timeout();
        let cancelled = cancelled.child_token();
        let _cancel_guard = cancelled.clone().drop_guard();
        let execution = Execution::new(
            upstream.clone(),
            catalog.clone(),
            access,
            cancelled,
            deadline,
            self.profile.call_timeout(),
        );
        let value = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            guest.run(&request.code, execution)
        })
        .await??;
        Ok(CallToolResult::structured(json!({"value": value})))
    }
}

impl ServerHandler for Adapter {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder().enable_tools().build(),
        )
        .with_instructions(
            "Find allowed upstream tools with code_search. In a script, use mcp.call(name, args) and return a JSON value.",
        )
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let readonly = ToolAnnotations::new().read_only(true).destructive(false);
        let script_schema = Arc::new(as_schema(json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["code"],
            "properties": {"code": {"type": "string"}}
        })));
        let mut tools = vec![
            Tool::new(
                "code_search",
                "Find allowed upstream tools and their input schemas.",
                as_schema(json!({
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "query": {"type": "string", "description": "Case-insensitive name or description substring"},
                        "scope": {"type": "string", "enum": ["read", "write"], "default": "read", "description": "List tools available to code_read or code_write"},
                        "offset": {"type": "integer", "minimum": 0, "default": 0},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20}
                    }
                })),
            )
            .with_annotations(readonly.clone()),
            Tool::new(
                "code_read",
                "Run a synchronous JavaScript function body. Call allowed tools with mcp.call(name, args) and return a JSON value.",
                script_schema.clone(),
            )
            .with_annotations(readonly),
        ];
        if self.advertise_write {
            tools.push(
                Tool::new(
                    "code_write",
                    "Run a synchronous JavaScript function body. Use mcp.call(name, args) with configured read or write tools and return a JSON value. Upstream changes can persist after a failure.",
                    script_schema,
                )
                .with_annotations(ToolAnnotations::new().read_only(false).destructive(true).idempotent(false)),
            );
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let args = request.arguments.unwrap_or_default();
        let result = match request.name.as_ref() {
            "code_search" => self.search(args, context.ct).await,
            "code_read" => self.run_script(Access::Read, args, context.ct).await,
            "code_write" if self.advertise_write => {
                self.run_script(Access::Write, args, context.ct).await
            }
            _ => return Err(ErrorData::method_not_found::<CallToolRequestMethod>()),
        };
        let result = result.unwrap_or_else(|error| {
            CallToolResult::error(vec![ContentBlock::text(error.to_string())])
        });
        Ok(CallToolResponse::Complete(result))
    }
}

fn as_schema(value: serde_json::Value) -> JsonObject {
    value.as_object().expect("tool schema is an object").clone()
}
