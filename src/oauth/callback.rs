use std::{collections::HashSet, convert::Infallible, time::Duration};

use anyhow::{Context, Result, anyhow};
use http_body_util::Full;
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use rmcp::transport::auth::AuthorizationCallback;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

pub(super) async fn bind() -> Result<(TcpListener, Url)> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .context("Cannot bind the OAuth loopback callback")?;
    let redirect = Url::parse(&format!("http://{}/callback", listener.local_addr()?))?;
    Ok((listener, redirect))
}

pub(super) async fn receive(
    listener: TcpListener,
    redirect: &Url,
) -> Result<AuthorizationCallback> {
    timeout(Duration::from_secs(180), async {
        loop {
            let (stream, _) = listener.accept().await?;
            let (send, mut received) = oneshot::channel();
            let send = std::sync::Mutex::new(Some(send));
            let service = service_fn(|request| {
                let outcome = parse(request, redirect);
                let status = match outcome.as_ref() {
                    Some(Ok(_)) => StatusCode::OK,
                    _ => StatusCode::BAD_REQUEST,
                };
                if let Some(outcome) = outcome
                    && let Some(send) = send.lock().expect("OAuth callback lock").take()
                {
                    let _ = send.send(outcome);
                }
                let body = if status == StatusCode::OK {
                    "Authorization response received. Return to the terminal."
                } else {
                    "Invalid or declined OAuth callback. Return to the terminal."
                };
                let response = Response::builder()
                    .status(status)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .header(header::CACHE_CONTROL, "no-store")
                    .header("Referrer-Policy", "no-referrer")
                    .body(Full::new(Bytes::from_static(body.as_bytes())))
                    .expect("valid OAuth callback response");
                std::future::ready(Ok::<_, Infallible>(response))
            });
            let connection = http1::Builder::new()
                .keep_alive(false)
                .max_buf_size(8192)
                .serve_connection(TokioIo::new(stream), service);
            let _ = timeout(Duration::from_secs(3), connection).await;
            if let Ok(outcome) = received.try_recv() {
                return outcome;
            }
        }
    })
    .await
    .context("OAuth callback timed out")?
}

fn parse(request: Request<Incoming>, redirect: &Url) -> Option<Result<AuthorizationCallback>> {
    let uri = request.uri();
    if request.method() != hyper::Method::GET
        || uri.scheme().is_some()
        || uri.authority().is_some()
        || uri.path() != redirect.path()
        || request
            .headers()
            .get(header::HOST)
            .and_then(|host| host.to_str().ok())
            != Some(redirect.authority())
    {
        return None;
    }
    let mut callback = redirect.clone();
    callback.set_query(uri.query());
    let mut fields = HashSet::new();
    for (key, _) in callback.query_pairs() {
        if matches!(key.as_ref(), "code" | "state" | "iss" | "error") && !fields.insert(key) {
            return Some(Err(anyhow!("OAuth callback repeated a parameter")));
        }
    }
    if fields.contains("error") {
        return Some(Err(anyhow!("OAuth authorization was declined")));
    }
    Some(
        AuthorizationCallback::from_redirect_url(callback.as_str())
            .ok()
            .filter(|response| !response.code.is_empty() && !response.csrf_token.is_empty())
            .ok_or_else(|| anyhow!("OAuth callback is missing the authorization code or state")),
    )
}
