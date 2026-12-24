# code-modded-mcp

Run synchronous JavaScript over a trusted MCP server. Use one script to call several upstream tools and return the data your MCP client needs. The adapter exposes `code_search` and `code_read` over stdio. A profile can also enable `code_write`. Each adapter process connects to one upstream over stdio, Streamable HTTP, or Codex App Server.

## Install and configure

Download the archive for Linux x86-64 or macOS arm64 from a successful run of the [CI workflow](https://github.com/insomnes/code-modded-mcp/actions/workflows/ci.yml). Extract the archive and place `code-modded-mcp` where your MCP client can run it.

For a local trial, use [examples/fixture.toml](examples/fixture.toml) with Python 3 and launch the adapter from the checkout root. If the client uses a different working directory, set the fixture script path in the profile to an absolute path.

Configure the MCP client to launch the adapter. For clients that use an `mcpServers` object, the entry looks like this.

```json
{
  "mcpServers": {
    "code-mode": {
      "command": "/path/to/code-modded-mcp",
      "args": ["--profile", "/path/to/profile.toml"]
    }
  }
}
```

The profile's `allowlist` contains exact names of upstream read tools. For stdio, configure `command`, `args`, and `pass_env` under `[upstream]`. The adapter passes `PATH` and the named environment variables to the child. For HTTP, see [examples/streamable-http.toml](examples/streamable-http.toml). Set `bearer_token_env` to the name of an environment variable if the server requires a bearer token. Use HTTPS for remote endpoints.

### Codex

Add a server entry to your [Codex MCP configuration](https://learn.chatgpt.com/docs/extend/mcp?surface=cli#configure-with-configtoml).

```toml
[mcp_servers.code_mode]
command = "/path/to/code-modded-mcp"
args = ["--profile", "/path/to/profile.toml"]
```

Start a new Codex session and use `code_search` and `code_read` from `code_mode`. A profile can also expose [`code_write`](#opt-in-to-writes).

For an existing Streamable HTTP upstream, point `--profile` at an HTTP profile and forward the bearer token variable if that profile requires one.

Give each upstream its own Codex server entry and adapter profile. Use the adapter as the only connection to that upstream in the Codex profile when its allowlist must apply to every call.

### Connect directly with OAuth

Use a Streamable HTTP profile with an `[upstream.oauth]` table. The server must support public dynamic client registration with PKCE. The resource, issuer, and authorization endpoints must use the same HTTPS origin and URLs free of user information, queries, and fragments. Use the exact issuer string from authorization-server metadata.

```toml
lazy_upstream = true
allowlist = ["get_merge_request"]

[upstream]
transport = "streamable_http"
url = "https://gitlab.example.com/api/v4/mcp"

[upstream.oauth]
issuer = "https://gitlab.example.com"
scopes = ["mcp"]
credentials_file = "/path/to/private-directory/gitlab-oauth.json"
accept_single_resource_array = true
```

Enable `accept_single_resource_array` for servers that return `resource` as a JSON array. The adapter accepts exactly one entry, which must equal the configured MCP URL. The adapter also checks the issuer against both discovery documents. Omit the option for servers that return a string.

Create the credential directory outside the checkout with mode `0700` and set the absolute file path in the profile. Run the login command.

```bash
code-modded-mcp login --profile /path/to/profile.toml
```

Open the printed URL in a browser on the same machine and complete consent. The login command listens on a loopback port for the callback and writes credentials to the configured private file. Give each resource or scope set its own credential file. Before dispatch, the adapter refreshes expiring tokens when the provider supplies expiry information and a refresh token. Run login again if the provider revokes authorization, then restart sessions that used the previous login.

Point your Codex server entry at this profile. OAuth and `bearer_token_env` are separate authentication modes. The OAuth transport connects directly, using public DNS answers or an explicitly configured private IP address with a matching certificate. For a private certificate authority, use the system trust store or set `SSL_CERT_FILE` to a trusted PEM bundle for the login and adapter processes.

### Reuse Codex-managed OAuth

Start with [examples/codex-app-server.toml](examples/codex-app-server.toml) with an authenticated HTTP MCP registration in Codex. Set `upstream.server` to the registration name and replace the example tool names. The adapter starts an owned Codex App Server and an ephemeral thread with only that configured server enabled. Codex handles credentials and makes the tool calls. The transport supports directly configured HTTP registrations. The bridge was tested with Codex CLI 0.180.0 and requires thread-scoped MCP discovery and direct tool calls in App Server.

Configure the outer Codex session to launch the adapter with that profile.

```toml
[mcp_servers.upstream_code]
command = "/path/to/code-modded-mcp"
args = ["--profile", "/path/to/codex-app-server.toml"]
env_vars = ["HOME"]

[mcp_servers.upstream_code.tools.code_write]
approval_mode = "prompt"
```

Forward any additional variables your Codex login needs through both `env_vars` and `pass_env`. If you use a custom `CODEX_HOME`, pass it in both places. To apply the adapter allowlists to all calls, disable the direct MCP registration in the Codex profile that launches the adapter. The adapter starts its own thread with that registration enabled and preserves its configured tool filters.

A Codex approval for `code_write` covers the script as a whole. Direct App Server calls run without a separate model approval for each operation. Your outer Codex approval policy determines whether it prompts. Grant write access only to exact tool names you authorize for that script.

The Codex transport sends one call at a time through its owned App Server. If the adapter stops waiting for an in-flight call, it terminates that connection. The result of a dispatched write can be unknown. Check the upstream for the effect and restart the adapter before sending further calls.

### Defer the upstream connection

Set `lazy_upstream = true` at the top level of the profile, before `[upstream]`. The adapter serves MCP initialization and `tools/list` locally. The first `code_search`, `code_read`, or `code_write` call connects to the upstream and discovers its tools. Concurrent first calls share initialization. Later calls reuse the initialized session.

Lazy mode advertises `code_write` when `write_allowlist` contains at least one name. At call time, `code_write` returns an error if the upstream catalog contains none of those names. The adapter checks each script tool call against the discovered catalog and the applicable allowlist. The client's approval policy for `code_write` still applies.

If initialization fails, the call returns an error and a later call can try to connect again. The first call includes upstream initialization time before the script deadline starts.

The default, `lazy_upstream = false`, connects and discovers tools at startup. It advertises `code_write` only when the upstream catalog contains a name from `write_allowlist`.

## Call the adapter

Call `code_search` with `{"query":"fixture_echo"}` to find matching tools and input schemas. Omit `query` to browse all allowed tools. Use the returned `nextOffset` with `offset` to read another page. The `limit` defaults to 20 and accepts values from 1 to 50.

Pass a synchronous JavaScript function body in `code_read`'s `code` argument. The tool returns the script's JSON value in `structuredContent.value`. For example, this script uses the synthetic profile in [examples/fixture.toml](examples/fixture.toml).

```javascript
const answer = mcp.call("fixture_echo", { readings: [2, 5, 9] });
if (!answer.ok) return answer.error ?? answer.result;
const { readings } = answer.result.structuredContent.arguments;
return { count: readings.length, max: Math.max(...readings) };
```

`mcp.call(name, arguments)` takes an object as its second argument. Omitting it sends an empty object. A completed tool call returns `{ok, result}`, where `result` carries the upstream MCP tool result. An upstream tool result with `isError: true` sets `ok` to false. A denial, timeout, oversized reply, or transport failure returns `{ok: false, error: {code}}`. A script can keep earlier results and choose its next action after a failed call.

## Opt in to writes

Add a `write_allowlist` with the exact upstream names the client may execute as writes. Write access includes tools that declare destructive behavior when the profile explicitly names them. Tool advertisement depends on the [connection mode](#defer-the-upstream-connection).

`code_write` accepts the same `{"code":"..."}` argument as `code_read`. Its scripts can call eligible read tools and tools listed in `write_allowlist`. Use `code_search` with `{"scope":"write"}` to see that set. Each tool name belongs to a single allowlist.

Try a synthetic write with [examples/fixture-write.toml](examples/fixture-write.toml) from the checkout root. This `code_write` script stores a value and reads it back from the fixture.

```javascript
const saved = mcp.call("fixture_write", { value: 42 });
if (!saved.ok) return saved.error ?? saved.result;
return mcp.call("fixture_state", {}).result.structuredContent;
```

The adapter submits each tool call at most once. Earlier writes can persist when a later call fails, or when the script is cancelled or times out. Check upstream state before retrying a write with an unknown outcome.

## Permissions and limits

Use upstreams whose behavior and credentials you control. The adapter applies the profile to tool discovery and every dispatch. The default `code_search` scope and `code_read` use eligible tools from `allowlist`. The adapter excludes tools that declare `readOnlyHint: false` or `destructiveHint: true` from that set. Verify that each tool in `allowlist` is read-only when supplying credentials that can write. Restrict upstream account permissions to the intended operations. Catalog change notifications arrive asynchronously. Restart the adapter after changing its tool catalog.

Each script gets a fresh QuickJS guest in Wasmi. The guest has no network, filesystem, environment variables, or live system clock. The JSON bridge dispatches only allowed tools. Promise results are unsupported.

The defaults allow eight upstream calls per script, ten seconds per call, and a 30-second script deadline. The Wasm memory limit is 64 MiB. The script and final JSON value each have a 64 KiB size limit. Each bridge request is limited to 256 KiB and each reply to 4 MiB. The adapter runs up to four scripts at once. You can lower the time limits with `call_timeout_ms` and `script_timeout_ms` under `[limits]`. When a request times out or the client cancels it, the adapter stops waiting and attempts to cancel any in-flight upstream call. The upstream decides whether already dispatched work stops.

## Build from source

Install Rust 1.100 or newer and download [WASI SDK 32](https://github.com/WebAssembly/wasi-sdk/releases/tag/wasi-sdk-32) for your platform. Set the path to the extracted SDK and run the guest build before compiling the Rust binary.

```bash
env WASI_SDK_PATH=/path/to/wasi-sdk ./scripts/build-guest.sh
cargo build --locked --release
```

The guest build downloads and checks the pinned QuickJS-NG source archive. The executable embeds the compiled guest and needs only a profile and an upstream at runtime.

Project code uses [MITNC-1.0](LICENSE). QuickJS-NG and the Rust dependencies retain their upstream licenses.
