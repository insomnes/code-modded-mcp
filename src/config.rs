use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

pub const MAX_CALLS: usize = 8;
pub const MAX_CALL_MS: u64 = 10_000;
pub const MAX_OVERALL_MS: u64 = 30_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub upstream: UpstreamConfig,
    #[serde(default)]
    pub lazy_upstream: bool,
    #[serde(default)]
    pub allowlist: BTreeSet<String>,
    #[serde(default)]
    pub write_allowlist: BTreeSet<String>,
    #[serde(default)]
    limits: Limits,
}

#[derive(Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub enum UpstreamConfig {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        pass_env: Vec<String>,
    },
    StreamableHttp {
        url: String,
        bearer_token_env: Option<String>,
        oauth: Option<OAuthConfig>,
    },
    CodexAppServer {
        server: String,
        command: Option<String>,
        #[serde(default)]
        pass_env: Vec<String>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OAuthConfig {
    pub issuer: String,
    pub credentials_file: PathBuf,
    pub scopes: Vec<String>,
    #[serde(default)]
    pub accept_single_resource_array: bool,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    call_timeout_ms: u64,
    script_timeout_ms: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            call_timeout_ms: MAX_CALL_MS,
            script_timeout_ms: MAX_OVERALL_MS,
        }
    }
}

impl Profile {
    pub fn load(path: &Path) -> Result<Self> {
        let source = std::fs::read_to_string(path)
            .with_context(|| format!("Cannot read profile {}", path.display()))?;
        let profile: Self = toml::from_str(&source).map_err(|error| {
            // TOML diagnostics may quote values from local configuration files.
            anyhow::anyhow!("Invalid profile at byte range {:?}", error.span())
        })?;
        ensure!(
            !profile.allowlist.is_empty() || !profile.write_allowlist.is_empty(),
            "The profile must contain exact upstream tool names in allowlist or write_allowlist"
        );
        ensure!(
            profile
                .allowlist
                .iter()
                .chain(&profile.write_allowlist)
                .all(|name| !name.trim().is_empty()),
            "Tool names in allowlist and write_allowlist must be nonempty"
        );
        ensure!(
            profile.allowlist.is_disjoint(&profile.write_allowlist),
            "A tool name can appear in only one of allowlist and write_allowlist"
        );
        ensure!(
            (1..=MAX_CALL_MS).contains(&profile.limits.call_timeout_ms),
            "call_timeout_ms must be between 1 and {MAX_CALL_MS}"
        );
        ensure!(
            (1..=MAX_OVERALL_MS).contains(&profile.limits.script_timeout_ms),
            "script_timeout_ms must be between 1 and {MAX_OVERALL_MS}"
        );
        if let UpstreamConfig::StreamableHttp {
            bearer_token_env,
            oauth: Some(oauth),
            ..
        } = &profile.upstream
        {
            ensure!(
                bearer_token_env.is_none(),
                "Configure either bearer_token_env or OAuth"
            );
            ensure!(
                oauth.credentials_file.is_absolute()
                    && oauth.credentials_file.file_name().is_some(),
                "OAuth credentials_file must be an absolute file path"
            );
            ensure!(
                !oauth.scopes.is_empty()
                    && oauth.scopes.iter().all(|scope| {
                        !scope.is_empty()
                            && scope
                                .bytes()
                                .all(|byte| matches!(byte, b'!' | b'#'..=b'[' | b']'..=b'~'))
                    }),
                "OAuth requires explicit nonempty scopes"
            );
        }
        Ok(profile)
    }

    pub fn call_timeout(&self) -> Duration {
        Duration::from_millis(self.limits.call_timeout_ms)
    }

    pub fn script_timeout(&self) -> Duration {
        Duration::from_millis(self.limits.script_timeout_ms)
    }
}
