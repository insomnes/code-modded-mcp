mod codex;
mod config;
mod guest;
mod server;
mod upstream;

use std::{env, path::Path};

use anyhow::{Result, ensure};
use rmcp::{ServiceExt, transport::stdio};
use tokio_util::task::TaskTracker;

use crate::{config::Profile, guest::Guest, server::Adapter};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if args.as_slice() == ["--version"] {
        println!("code-modded-mcp {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args.as_slice() == ["--help"] {
        println!("Usage: code-modded-mcp --profile <profile.toml>");
        return Ok(());
    }
    ensure!(
        args.len() == 2 && args[0] == "--profile",
        "Use code-modded-mcp --profile <profile.toml>"
    );
    let profile = Profile::load(Path::new(&args[1]))?;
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
