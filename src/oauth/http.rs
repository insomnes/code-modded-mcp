use std::{collections::HashMap, sync::Arc};

use futures::stream::BoxStream;
use reqwest::{
    Client,
    header::{HeaderName, HeaderValue},
};
use rmcp::{
    model::ClientJsonRpcMessage,
    transport::{
        auth::{AuthError, AuthorizationManager},
        streamable_http_client::{
            StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
            StreamableHttpResponseLimits,
        },
    },
};

use super::{HTTP_TIMEOUT, store::FileStore};

type Headers = HashMap<HeaderName, HeaderValue>;
type HttpError = StreamableHttpError<reqwest::Error>;
type Events = BoxStream<'static, Result<sse_stream::Sse, sse_stream::Error>>;

#[derive(Clone)]
pub struct OAuthMcpClient {
    client: Client,
    manager: Arc<AuthorizationManager>,
    store: FileStore,
}

impl OAuthMcpClient {
    pub(super) fn new(
        client: Client,
        manager: Arc<AuthorizationManager>,
        store: FileStore,
    ) -> Self {
        Self {
            client,
            manager,
            store,
        }
    }

    async fn token_for(&self, uri: &str) -> Result<Option<String>, HttpError> {
        if uri != self.store.resource() {
            return Err(HttpError::UnexpectedServerResponse(
                "OAuth resource URL mismatch".into(),
            ));
        }
        // Lock before checking expiry so concurrent adapter processes share one refresh.
        let _lock = self
            .store
            .lock()
            .await
            .map_err(|error| AuthError::CredentialStoreError(error.to_string()))?;
        let token = tokio::time::timeout(HTTP_TIMEOUT, self.manager.get_access_token())
            .await
            .map_err(|_| {
                AuthError::AuthorizationFailed("OAuth access token request timed out".into())
            })?
            .map_err(|error| match error {
                AuthError::AuthorizationRequired => error,
                _ => AuthError::AuthorizationFailed("Cannot get an OAuth access token".into()),
            })?;
        Ok(Some(token))
    }
}

impl StreamableHttpClient for OAuthMcpClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        _: Option<String>,
        headers: Headers,
    ) -> Result<StreamableHttpPostResponse, HttpError> {
        let token = self.token_for(&uri).await?;
        self.client
            .post_message(uri, message, session_id, token, headers)
            .await
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        _: Option<String>,
        headers: Headers,
        limits: StreamableHttpResponseLimits,
    ) -> Result<StreamableHttpPostResponse, HttpError> {
        let token = self.token_for(&uri).await?;
        self.client
            .post_message_with_response_limits(uri, message, session_id, token, headers, limits)
            .await
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        _: Option<String>,
        headers: Headers,
    ) -> Result<(), HttpError> {
        let token = self.token_for(&uri).await?;
        self.client
            .delete_session(uri, session_id, token, headers)
            .await
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        _: Option<String>,
        headers: Headers,
    ) -> Result<Events, HttpError> {
        let token = self.token_for(&uri).await?;
        self.client
            .get_stream(uri, session_id, last_event_id, token, headers)
            .await
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        _: Option<String>,
        headers: Headers,
        max_sse_event_size: usize,
    ) -> Result<Events, HttpError> {
        let token = self.token_for(&uri).await?;
        self.client
            .get_stream_with_max_sse_event_size(
                uri,
                session_id,
                last_event_id,
                token,
                headers,
                max_sse_event_size,
            )
            .await
    }
}
