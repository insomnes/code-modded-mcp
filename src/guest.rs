use std::{
    io,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use rmcp::{
    model::{CallToolRequestParams, CallToolResult, JsonObject},
    service::{Peer, RoleClient},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
use wasmi::{
    Caller, Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
    TypedResumableCall,
};

use crate::{
    config::MAX_CALLS,
    upstream::{Access, Catalog},
};

const MEMORY_BYTES: usize = 64 * 1024 * 1024;
pub const SCRIPT_BYTES: usize = 64 * 1024;
pub const RESULT_BYTES: usize = 64 * 1024;
const BRIDGE_REQUEST_BYTES: usize = 256 * 1024;
const BRIDGE_REPLY_BYTES: usize = 4 * 1024 * 1024;
const FUEL_SLICE: u64 = 100_000;
const WASM: &[u8] = include_bytes!("../target/guest.wasm");

#[derive(Clone)]
pub struct Guest {
    linker: Linker<Execution>,
    module: Module,
}

pub struct Execution {
    pub peer: Peer<RoleClient>,
    pub catalog: Catalog,
    pub cancelled: CancellationToken,
    pub deadline: Instant,
    pub call_timeout: Duration,
    pub runtime: Handle,
    access: Access,
    remaining_calls: usize,
    limits: StoreLimits,
}

impl Execution {
    pub fn new(
        peer: Peer<RoleClient>,
        catalog: Catalog,
        access: Access,
        cancelled: CancellationToken,
        deadline: Instant,
        call_timeout: Duration,
    ) -> Self {
        Self {
            peer,
            catalog,
            access,
            cancelled,
            deadline,
            call_timeout,
            runtime: Handle::current(),
            remaining_calls: MAX_CALLS,
            limits: StoreLimitsBuilder::new().memory_size(MEMORY_BYTES).build(),
        }
    }

    fn check(&self) -> Result<()> {
        ensure!(!self.cancelled.is_cancelled(), "Script cancelled");
        ensure!(Instant::now() < self.deadline, "Script deadline exceeded");
        Ok(())
    }

    fn call(&mut self, request: ToolCall, max_bytes: usize) -> Vec<u8> {
        if !self.catalog.permits(self.access, &request.name) {
            return call_error("tool_denied");
        }
        if self.remaining_calls == 0 {
            return call_error("call_limit");
        }
        if self.check().is_err() {
            return call_error("script_stopped");
        }
        self.remaining_calls -= 1;
        let timeout = self
            .call_timeout
            .min(self.deadline.saturating_duration_since(Instant::now()));
        let params = CallToolRequestParams::new(request.name).with_arguments(request.arguments);
        self.runtime.block_on(async {
            let response = tokio::select! {
                biased;
                _ = self.cancelled.cancelled() => return call_error("script_stopped"),
                _ = self.catalog.changed.cancelled() => return call_error("tool_denied"),
                response = tokio::time::timeout(timeout, self.peer.call_tool(params)) => response,
            };
            match response {
                Ok(Ok(result)) => {
                    let reply = ToolReply {
                        ok: !result.is_error.unwrap_or(false),
                        result,
                    };
                    encode_bounded(&reply, max_bytes).unwrap_or_else(|_| call_error("reply_limit"))
                }
                Ok(Err(_)) => call_error("upstream_error"),
                Err(_) => call_error("call_timeout"),
            }
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolCall {
    name: String,
    arguments: JsonObject,
}

#[derive(Serialize)]
struct ToolReply {
    ok: bool,
    result: CallToolResult,
}

fn call_error(code: &str) -> Vec<u8> {
    json!({"ok": false, "error": {"code": code}})
        .to_string()
        .into_bytes()
}

pub fn encode_bounded(value: &impl Serialize, limit: usize) -> serde_json::Result<Vec<u8>> {
    struct Bounded {
        bytes: Vec<u8>,
        limit: usize,
    }

    impl io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.limit - self.bytes.len() {
                return Err(io::Error::other("JSON size limit exceeded"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut out = Bounded {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut out, value)?;
    Ok(out.bytes)
}

fn bridge_call(
    mut caller: Caller<'_, Execution>,
    request: u32,
    len: u32,
    reply: u32,
    capacity: u32,
) -> Result<i32, wasmi::Error> {
    let memory = caller
        .get_export("memory")
        .and_then(|e| e.into_memory())
        .ok_or_else(|| wasmi::Error::new("Missing guest memory"))?;
    let (request, len, reply, capacity) = (
        request as usize,
        len as usize,
        reply as usize,
        capacity as usize,
    );
    let invalid = || wasmi::Error::new("Invalid tool bridge buffer");
    if len > BRIDGE_REQUEST_BYTES || capacity > BRIDGE_REPLY_BYTES {
        return Err(invalid());
    }

    let data = memory.data(&caller);
    let json = data
        .get(request..request.checked_add(len).ok_or_else(invalid)?)
        .ok_or_else(invalid)?;
    data.get(reply..reply.checked_add(capacity).ok_or_else(invalid)?)
        .ok_or_else(invalid)?;
    let decoded = serde_json::from_slice(json);
    let bytes = match decoded {
        Ok(call) => caller.data_mut().call(call, capacity),
        Err(_) => call_error("invalid_arguments"),
    };
    if bytes.len() > capacity {
        return Err(invalid());
    }
    memory
        .write(&mut caller, reply, &bytes)
        .map_err(|_| invalid())?;
    Ok(bytes.len() as i32)
}

impl Guest {
    pub fn compile() -> Result<Self> {
        let mut config = Config::default();
        config.consume_fuel(true);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, WASM)?;
        let mut linker = Linker::new(&engine);
        linker.func_wrap("mcp", "call", bridge_call)?;

        // The WASI libc does not receive host clocks or file descriptors.
        const WASI: &str = "wasi_snapshot_preview1";
        const BADF: i32 = 8;
        linker.func_wrap(WASI, "fd_close", |_: u32| BADF)?;
        linker.func_wrap(WASI, "fd_fdstat_get", |_: u32, _: u32| BADF)?;
        linker.func_wrap(WASI, "fd_seek", |_: u32, _: i64, _: u32, _: u32| BADF)?;
        linker.func_wrap(WASI, "fd_write", |_: u32, _: u32, _: u32, _: u32| BADF)?;
        linker.func_wrap(
            WASI,
            "clock_time_get",
            |mut caller: Caller<'_, Execution>, _: u32, _: i64, ptr: u32| -> i32 {
                let memory = caller.get_export("memory").and_then(|e| e.into_memory());
                match memory.and_then(|m| m.write(&mut caller, ptr as usize, &[0; 8]).ok()) {
                    Some(()) => 0,
                    None => 21, // WASI EFAULT
                }
            },
        )?;
        Ok(Self { linker, module })
    }

    pub fn run(&self, script: &str, execution: Execution) -> Result<Value> {
        execution.check()?;
        ensure!(script.len() <= SCRIPT_BYTES, "Script exceeds 64 KiB");
        let source = format!("(function () {{\n\"use strict\";\n{script}\n}})()");
        let mut store = Store::new(self.module.engine(), execution);
        store.limiter(|execution| &mut execution.limits);
        store.set_fuel(FUEL_SLICE)?;
        let instance = self
            .linker
            .instantiate_and_start(&mut store, &self.module)?;
        instance
            .get_typed_func::<(), ()>(&store, "_initialize")?
            .call(&mut store, ())?;
        let source_ptr = instance
            .get_typed_func::<(), u32>(&store, "source_address")?
            .call(&mut store, ())?;
        let result_ptr = instance
            .get_typed_func::<(), u32>(&store, "result_address")?
            .call(&mut store, ())?;
        let memory = instance
            .get_memory(&store, "memory")
            .context("Missing guest memory")?;
        memory.write(&mut store, source_ptr as usize, source.as_bytes())?;
        let evaluate = instance.get_typed_func::<u32, i32>(&store, "evaluate")?;
        store.set_fuel(FUEL_SLICE)?;
        let mut running = evaluate.call_resumable(&mut store, source.len() as u32);
        let len = loop {
            store.data().check()?;
            match running.context("JavaScript guest trapped")? {
                TypedResumableCall::Finished(len) => break len,
                TypedResumableCall::OutOfFuel(call) => {
                    store.set_fuel(FUEL_SLICE.max(call.required_fuel()))?;
                    running = call.resume(&mut store);
                }
                TypedResumableCall::HostTrap(_) => bail!("JavaScript tool bridge trapped"),
            }
        };
        match len {
            -1 => bail!("JavaScript failed or did not return a synchronous JSON value"),
            -2 => bail!("Script result exceeds 64 KiB"),
            _ => ensure!(
                (0..=RESULT_BYTES as i32).contains(&len),
                "Invalid guest result length"
            ),
        }
        let mut bytes = vec![0; len as usize];
        memory.read(&store, result_ptr as usize, &mut bytes)?;
        let value = serde_json::from_slice(&bytes).context("Guest result is not supported JSON")?;
        store.data().check()?;
        Ok(value)
    }
}
