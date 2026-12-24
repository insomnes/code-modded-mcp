mod callback;
mod http;
mod store;

use std::{env, fs, io::Write, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use reqwest::{Client, StatusCode, Url};
use rmcp::transport::{
    OAuthAddressPolicy,
    auth::{
        AuthError, AuthorizationManager, AuthorizationMetadata, CredentialStore,
        InMemoryCredentialStore,
    },
};
use serde::{Deserialize, de::DeserializeOwned};

use crate::config::OAuthConfig;
use store::{Binding, FileStore};

pub use http::OAuthMcpClient;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_METADATA_BYTES: usize = 1024 * 1024;
const LOGIN_REQUIRED: &str = "Run code-modded-mcp login --profile <profile.toml>";

#[derive(Deserialize)]
struct ResourceMetadata {
    resource: ResourceIdentifier,
    authorization_servers: Vec<String>,
    signed_metadata: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ResourceIdentifier {
    Scalar(String),
    Singleton([String; 1]),
}

struct Provider {
    client: Client,
    manager: AuthorizationManager,
    store: FileStore,
}

impl Provider {
    async fn discover(resource: &str, config: &OAuthConfig) -> Result<Self> {
        let base = https_url(resource)?;
        ensure!(
            resource == base.as_str(),
            "OAuth requires a canonical resource URL"
        );
        let issuer = https_url(&config.issuer)?;
        ensure!(
            issuer.origin() == base.origin(),
            "OAuth issuer must share the resource origin"
        );
        let client = restricted_client(&base).await?;

        let metadata: ResourceMetadata =
            get_metadata(&client, &well_known(&base, "oauth-protected-resource"))
                .await
                .context("Cannot read OAuth protected-resource metadata")?;
        ensure!(
            metadata.signed_metadata.is_none(),
            "Signed protected-resource metadata is unsupported"
        );
        let identified = match &metadata.resource {
            ResourceIdentifier::Scalar(value) => value,
            ResourceIdentifier::Singleton([value]) if config.accept_single_resource_array => value,
            ResourceIdentifier::Singleton(_) => {
                anyhow::bail!("OAuth resource metadata must contain a string")
            }
        };
        ensure!(
            identified == resource,
            "OAuth protected-resource URL mismatch"
        );
        ensure!(
            metadata
                .authorization_servers
                .iter()
                .any(|server| server == &config.issuer),
            "OAuth protected resource does not advertise the configured issuer"
        );

        let authorization: AuthorizationMetadata =
            get_metadata(&client, &well_known(&issuer, "oauth-authorization-server"))
                .await
                .context("Cannot read OAuth authorization-server metadata")?;
        ensure!(
            authorization.issuer.as_deref() == Some(config.issuer.as_str()),
            "OAuth authorization-server issuer mismatch"
        );
        let endpoints = [
            Some(authorization.authorization_endpoint.as_str()),
            Some(authorization.token_endpoint.as_str()),
            authorization.registration_endpoint.as_deref(),
        ];
        for endpoint in endpoints.into_iter().flatten() {
            ensure!(
                https_url(endpoint)?.origin() == base.origin(),
                "OAuth endpoints must share the resource origin"
            );
        }
        let store = FileStore::new(
            &config.credentials_file,
            Binding {
                resource: resource.into(),
                issuer: config.issuer.clone(),
                token_endpoint: authorization.token_endpoint.clone(),
                scopes: config.scopes.clone(),
            },
        );
        let mut manager = AuthorizationManager::new(base).await?;
        manager.with_client(client.clone())?;
        manager.set_expected_issuer(config.issuer.clone())?;
        manager.set_metadata(authorization);
        Ok(Self {
            client,
            manager,
            store,
        })
    }
}

fn https_url(input: &str) -> Result<Url> {
    let url = Url::parse(input).context("Invalid OAuth URL")?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "OAuth URLs require HTTPS without user information, a query, or a fragment"
    );
    Ok(url)
}

fn well_known(url: &Url, name: &str) -> String {
    format!(
        "{}/.well-known/{}{}",
        url.origin().ascii_serialization(),
        name,
        url.path().trim_end_matches('/')
    )
}

async fn restricted_client(base: &Url) -> Result<Client> {
    let policy = OAuthAddressPolicy::new(base);
    ensure!(
        policy.allows_url(base),
        "OAuth origin address is not allowed"
    );
    let mut builder = Client::builder()
        .no_proxy()
        .connect_timeout(HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    if let Some(host) = base.domain() {
        let answers = tokio::time::timeout(HTTP_TIMEOUT, tokio::net::lookup_host((host, 0)))
            .await
            .context("OAuth origin DNS lookup timed out")??;
        let addresses: Vec<_> = answers
            .filter(|address| policy.allows_resolved_ip(address.ip()))
            .collect();
        ensure!(!addresses.is_empty(), "OAuth origin has no allowed address");
        builder = builder.resolve_to_addrs(host, &addresses);
    }
    if let Some(path) = env::var_os("SSL_CERT_FILE") {
        let bundle = fs::read(path).context("Cannot read SSL_CERT_FILE")?;
        let roots =
            reqwest::Certificate::from_pem_bundle(&bundle).context("Invalid SSL_CERT_FILE")?;
        builder = builder.tls_certs_merge(roots);
    }
    Ok(builder.build()?)
}

async fn get_metadata<T: DeserializeOwned>(client: &Client, url: &str) -> Result<T> {
    let mut response = client.get(url).timeout(HTTP_TIMEOUT).send().await?;
    ensure!(
        response.status() == StatusCode::OK,
        "Unexpected OAuth metadata HTTP status {}",
        response.status()
    );
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len().saturating_add(chunk.len()) <= MAX_METADATA_BYTES,
            "OAuth metadata is too large"
        );
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).context("Invalid OAuth metadata format")
}

pub async fn login(resource: &str, config: &OAuthConfig) -> Result<()> {
    FileStore::directory(&config.credentials_file)?;
    let Provider {
        mut manager, store, ..
    } = Provider::discover(resource, config).await?;
    let transient = InMemoryCredentialStore::new();
    manager.set_credential_store(transient.clone());
    let (listener, redirect) = callback::bind().await?;
    let scopes: Vec<_> = config.scopes.iter().map(String::as_str).collect();
    let registered = tokio::time::timeout(
        HTTP_TIMEOUT,
        manager.register_client("code-modded-mcp", redirect.as_str(), &scopes),
    )
    .await
    .context("OAuth public client registration timed out")?
    .map_err(|_| anyhow!("OAuth public client registration failed"))?;
    ensure!(
        registered.client_secret.is_none(),
        "OAuth registration must return a public client"
    );
    let url = manager
        .get_authorization_url(&scopes)
        .await
        .map_err(|_| anyhow!("Cannot start OAuth authorization"))?;
    println!("Open this authorization URL in your browser:\n{url}");
    std::io::stdout().flush()?;
    let answer = callback::receive(listener, &redirect).await?;
    tokio::time::timeout(
        HTTP_TIMEOUT,
        manager.exchange_code_for_token_with_issuer(
            &answer.code,
            &answer.csrf_token,
            answer.issuer.as_deref(),
        ),
    )
    .await
    .context("OAuth token exchange timed out")?
    .map_err(|error| match error {
        AuthError::AuthorizationServerMismatch { .. }
        | AuthError::AuthorizationServerMissingIssuer { .. } => {
            anyhow!("OAuth callback issuer validation failed")
        }
        _ => anyhow!("OAuth callback validation or token exchange failed"),
    })?;
    let credentials = transient
        .load()
        .await?
        .filter(|credentials| credentials.token_response.is_some())
        .context("OAuth server did not return usable credentials")?;
    let _lock = store.lock().await?;
    store.save(credentials).await?;
    // The credentials are committed even if the reader closes stdout.
    let _ = writeln!(std::io::stdout().lock(), "OAuth login succeeded.");
    Ok(())
}

pub async fn connect(resource: &str, config: &OAuthConfig) -> Result<OAuthMcpClient> {
    FileStore::directory(&config.credentials_file)?;
    ensure!(config.credentials_file.try_exists()?, "{LOGIN_REQUIRED}");
    let Provider {
        client,
        mut manager,
        store,
    } = Provider::discover(resource, config).await?;
    let _lock = store.lock().await?;
    let credentials = store
        .load()
        .await?
        .filter(|credentials| credentials.token_response.is_some())
        .context(LOGIN_REQUIRED)?;
    let store = store.for_client(credentials.client_id);
    manager.set_credential_store(store.clone());
    ensure!(manager.initialize_from_store().await?, "{LOGIN_REQUIRED}");
    Ok(OAuthMcpClient::new(client, Arc::new(manager), store))
}
