use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use oauth2::{TokenResponse, basic::BasicTokenType};
use rmcp::transport::auth::{AuthError, CredentialStore, StoredCredentials};
use serde::{Deserialize, Serialize};

const MAX_CREDENTIAL_BYTES: u64 = 256 * 1024;

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub(super) struct Binding {
    pub resource: String,
    pub issuer: String,
    pub token_endpoint: String,
    pub scopes: Vec<String>,
}

#[derive(Deserialize, Serialize)]
struct Record {
    binding: Binding,
    credentials: StoredCredentials,
}

#[derive(Clone)]
pub(super) struct FileStore {
    path: PathBuf,
    binding: Binding,
    client_id: Option<String>,
}

impl FileStore {
    pub fn new(path: &Path, binding: Binding) -> Self {
        Self {
            path: path.to_owned(),
            binding,
            client_id: None,
        }
    }

    pub fn for_client(mut self, client_id: String) -> Self {
        self.client_id = Some(client_id);
        self
    }

    pub fn resource(&self) -> &str {
        &self.binding.resource
    }

    pub fn directory(path: &Path) -> Result<&Path> {
        let parent = path
            .parent()
            .context("OAuth credentials file needs a parent directory")?;
        let metadata = fs::symlink_metadata(parent)
            .context("Create a private directory for OAuth credentials with mode 0700")?;
        // SAFETY: geteuid has no arguments and no memory or lifetime requirements.
        let owner = unsafe { libc::geteuid() };
        ensure!(
            metadata.is_dir() && metadata.uid() == owner && metadata.mode() & 0o077 == 0,
            "OAuth credentials directory must be private and owned by the current user"
        );
        Ok(parent)
    }

    pub async fn lock(&self) -> Result<File> {
        Self::directory(&self.path)?;
        let mut name = self.path.as_os_str().to_owned();
        name.push(".lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600)
            .open(PathBuf::from(name))
            .context("Cannot open OAuth credential lock")?;
        Self::check_private_file(&file)?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                match file.try_lock() {
                    Ok(()) => return Ok(file),
                    Err(TryLockError::WouldBlock) => {
                        tokio::time::sleep(Duration::from_millis(20)).await
                    }
                    Err(TryLockError::Error(error)) => {
                        return Err(error).context("Cannot lock OAuth credentials");
                    }
                }
            }
        })
        .await
        .context("OAuth credential lock timed out")?
    }

    fn check_private_file(file: &File) -> Result<()> {
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no arguments and no memory or lifetime requirements.
        let owner = unsafe { libc::geteuid() };
        ensure!(
            metadata.is_file() && metadata.uid() == owner && metadata.mode() & 0o077 == 0,
            "OAuth credential files must be private regular files owned by the current user"
        );
        Ok(())
    }

    fn read(&self) -> Result<Option<StoredCredentials>> {
        Self::directory(&self.path)?;
        let opened = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&self.path);
        let file = match opened {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("Cannot open OAuth credentials"),
        };
        Self::check_private_file(&file)?;
        let mut data = Vec::new();
        file.take(MAX_CREDENTIAL_BYTES + 1).read_to_end(&mut data)?;
        ensure!(
            data.len() as u64 <= MAX_CREDENTIAL_BYTES,
            "OAuth credentials file is too large"
        );
        let record: Record = serde_json::from_slice(&data)
            .map_err(|_| anyhow::anyhow!("Malformed OAuth credentials file"))?;
        ensure!(
            record.binding == self.binding,
            "OAuth credentials belong to a different profile or token endpoint"
        );
        ensure!(
            self.client_id
                .as_ref()
                .is_none_or(|id| id == &record.credentials.client_id),
            "OAuth client changed. Restart the adapter."
        );
        check_bearer_token(&record.credentials)?;
        Ok(Some(record.credentials))
    }

    fn write(&self, credentials: StoredCredentials) -> Result<()> {
        check_bearer_token(&credentials)?;
        let directory = Self::directory(&self.path)?;
        let data = serde_json::to_vec(&Record {
            binding: self.binding.clone(),
            credentials,
        })
        .map_err(|_| anyhow::anyhow!("Cannot encode OAuth credentials"))?;
        ensure!(
            data.len() as u64 <= MAX_CREDENTIAL_BYTES,
            "OAuth credentials file is too large"
        );
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
        file.write_all(&data)?;
        file.as_file().sync_all()?;
        file.persist(&self.path)
            .context("Cannot install OAuth credentials")?;
        Ok(())
    }
}

fn check_bearer_token(credentials: &StoredCredentials) -> Result<()> {
    ensure!(
        credentials
            .token_response
            .as_ref()
            .is_some_and(|token| token.token_type() == &BasicTokenType::Bearer
                && !token.access_token().secret().is_empty()),
        "OAuth server did not return a usable bearer token"
    );
    Ok(())
}

#[async_trait::async_trait]
impl CredentialStore for FileStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        self.read()
            .map_err(|error| AuthError::CredentialStoreError(error.to_string()))
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        self.write(credentials)
            .map_err(|error| AuthError::CredentialStoreError(error.to_string()))
    }

    async fn clear(&self) -> Result<(), AuthError> {
        // Only an explicit successful login replaces a stored authorization.
        Err(AuthError::CredentialStoreError(
            "OAuth credentials no longer match. Run login again.".into(),
        ))
    }
}
