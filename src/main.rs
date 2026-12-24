mod codex;
mod config;
mod guest;
mod oauth;
mod server;
mod upstream;

use std::{env, path::Path};

use anyhow::Result;
use rmcp::{ServiceExt, transport::stdio};
use tokio_util::task::TaskTracker;

use crate::{
    config::{Profile, UpstreamConfig},
    guest::Guest,
    server::Adapter,
};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if args.as_slice() == ["--version"] {
        println!("code-modded-mcp {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args.as_slice() == ["--help"] {
        println!("Usage: code-modded-mcp --profile <profile.toml>");
        println!("       code-modded-mcp login --profile <profile.toml>");
        return Ok(());
    }
    let profile = match args.as_slice() {
        [flag, path] if flag == "--profile" => Profile::load(Path::new(path))?,
        [command, flag, path] if command == "login" && flag == "--profile" => {
            let profile = Profile::load(Path::new(path))?;
            let UpstreamConfig::StreamableHttp {
                url,
                oauth: Some(config),
                ..
            } = profile.upstream
            else {
                anyhow::bail!("login requires an OAuth-enabled Streamable HTTP profile");
            };
            return oauth::login(&url, &config).await;
        }
        _ => anyhow::bail!("Use code-modded-mcp --help"),
    };
    let guest = Guest::compile()?;
    let children = TaskTracker::new();
    let result = async {
        let server = Adapter::new(guest, profile, children.token())
            .await?
            .serve(stdio())
            .await?;
        server.waiting().await?;
        Ok(())
    }
    .await;
    children.close();
    children.wait().await;
    result
}
