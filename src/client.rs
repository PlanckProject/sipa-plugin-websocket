use std::str::FromStr;
use std::time::Duration;

use base64::Engine as _;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL, USER_AGENT};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

use super::error::WsClientError;
use super::request::WsRequest;
use super::types::{WsApiKeyLocation, WsAuth, WsCloseFrame, WsMessage};

type InnerWsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Default client-wide configuration for [`WsClient`].
#[derive(Debug, Clone)]
pub struct WsClientConfig {
    pub default_user_agent: String,
    pub default_connect_timeout: Duration,
}

impl Default for WsClientConfig {
    fn default() -> Self {
        Self {
            default_user_agent: format!("sipa/{}", env!("CARGO_PKG_VERSION")),
            default_connect_timeout: Duration::from_secs(10),
        }
    }
}

/// Asynchronous WebSocket client built on [`tokio_tungstenite`] and [`http`].
#[derive(Debug, Clone, Default)]
pub struct WsClient {
    config: WsClientConfig,
}

impl WsClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(config: WsClientConfig) -> Self {
        Self { config }
    }

    /// Establishes a WebSocket connection for the given [`WsRequest`].
    pub async fn connect(&self, request: &WsRequest) -> Result<WsConnection, WsClientError> {
        let mut parsed_url = url::Url::parse(&request.url)
            .map_err(|err| WsClientError::InvalidUrl(format!("{}: {err}", request.url)))?;

        match parsed_url.scheme() {
            "ws" | "wss" => {}
            other => return Err(WsClientError::UnsupportedScheme(other.to_string())),
        }

        // Attach query parameters and query-based API keys
        if !request.query_params.is_empty()
            || matches!(
                request.auth,
                WsAuth::ApiKey {
                    location: WsApiKeyLocation::Query,
                    ..
                }
            )
        {
            let mut pairs = parsed_url.query_pairs_mut();
            for (k, v) in &request.query_params {
                pairs.append_pair(k, v);
            }
            if let WsAuth::ApiKey {
                key,
                value,
                location: WsApiKeyLocation::Query,
            } = &request.auth
            {
                pairs.append_pair(key, value);
            }
        }

        // Build standard tungstenite handshake request (populates Host, Upgrade, Sec-WebSocket-Key, etc.)
        let mut ws_req = parsed_url.as_str().into_client_request()?;
        let headers = ws_req.headers_mut();

        // User-Agent
        let ua = request
            .user_agent
            .as_deref()
            .unwrap_or(&self.config.default_user_agent);
        let ua_val = HeaderValue::from_str(ua).map_err(|err| {
            WsClientError::InvalidHeaderValue {
                name: USER_AGENT.to_string(),
                source: err.to_string(),
            }
        })?;
        headers.insert(USER_AGENT, ua_val);

        // Subprotocols (Sec-WebSocket-Protocol)
        if !request.subprotocols.is_empty() {
            let joined = request.subprotocols.join(", ");
            let val = HeaderValue::from_str(&joined).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: SEC_WEBSOCKET_PROTOCOL.to_string(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(SEC_WEBSOCKET_PROTOCOL, val);
        }

        // Authentication headers
        apply_auth_headers(headers, &request.auth)?;

        // Caller-provided custom headers (can override defaults)
        for (name, value) in &request.headers {
            headers.insert(name.clone(), value.clone());
        }

        let ws_config = request.protocol_config.to_tungstenite_config();
        let disable_nagle = request.protocol_config.disable_nagle;
        let timeout = request
            .connect_timeout
            .unwrap_or(self.config.default_connect_timeout);

        if parsed_url.scheme() == "wss" {
            ensure_rustls_crypto_provider();
        }

        let connect_fut = connect_async_with_config(ws_req, Some(ws_config), disable_nagle);
        let (stream, response) = tokio::time::timeout(timeout, connect_fut)
            .await
            .map_err(|_| {
                WsClientError::Timeout(format!("handshake exceeded {}ms", timeout.as_millis()))
            })??;

        let response_status = response.status();
        let response_headers = response.headers().clone();
        let negotiated_subprotocol = response_headers
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        Ok(WsConnection {
            stream,
            url: parsed_url.to_string(),
            response_status,
            response_headers,
            negotiated_subprotocol,
        })
    }
}

/// An active bidirectional WebSocket connection.
pub struct WsConnection {
    stream: InnerWsStream,
    pub url: String,
    pub response_status: StatusCode,
    pub response_headers: HeaderMap,
    pub negotiated_subprotocol: Option<String>,
}

impl WsConnection {
    pub async fn send(&mut self, message: WsMessage) -> Result<(), WsClientError> {
        self.stream.send(message.into_tungstenite()).await?;
        Ok(())
    }

    pub async fn send_text(&mut self, text: impl Into<String>) -> Result<(), WsClientError> {
        self.send(WsMessage::Text(text.into())).await
    }

    pub async fn send_json(&mut self, value: &serde_json::Value) -> Result<(), WsClientError> {
        let serialized = serde_json::to_string(value)
            .map_err(|err| WsClientError::Serialization(err.to_string()))?;
        self.send_text(serialized).await
    }

    pub async fn send_binary(&mut self, data: impl Into<Vec<u8>>) -> Result<(), WsClientError> {
        self.send(WsMessage::Binary(data.into())).await
    }

    pub async fn ping(&mut self, payload: impl Into<Vec<u8>>) -> Result<(), WsClientError> {
        self.send(WsMessage::Ping(payload.into())).await
    }

    pub async fn recv(&mut self) -> Option<Result<WsMessage, WsClientError>> {
        while let Some(item) = self.stream.next().await {
            match item {
                Ok(msg) => {
                    if let Some(converted) = WsMessage::from_tungstenite(msg) {
                        return Some(Ok(converted));
                    }
                }
                Err(err) => return Some(Err(WsClientError::from(err))),
            }
        }
        None
    }

    pub async fn close(&mut self, frame: Option<WsCloseFrame>) -> Result<(), WsClientError> {
        self.send(WsMessage::Close(frame)).await
    }

    /// Splits this connection into independent [`WsSender`] and [`WsReceiver`] halves
    /// for concurrent reading and writing (e.g., from separate UI and background tasks).
    pub fn split(self) -> (WsSender, WsReceiver) {
        let (sink, stream) = self.stream.split();
        (WsSender { sink }, WsReceiver { stream })
    }
}

/// Write half of a split [`WsConnection`].
pub struct WsSender {
    sink: SplitSink<InnerWsStream, Message>,
}

impl WsSender {
    pub async fn send(&mut self, message: WsMessage) -> Result<(), WsClientError> {
        self.sink.send(message.into_tungstenite()).await?;
        Ok(())
    }

    pub async fn send_text(&mut self, text: impl Into<String>) -> Result<(), WsClientError> {
        self.send(WsMessage::Text(text.into())).await
    }

    pub async fn send_json(&mut self, value: &serde_json::Value) -> Result<(), WsClientError> {
        let serialized = serde_json::to_string(value)
            .map_err(|err| WsClientError::Serialization(err.to_string()))?;
        self.send_text(serialized).await
    }

    pub async fn send_binary(&mut self, data: impl Into<Vec<u8>>) -> Result<(), WsClientError> {
        self.send(WsMessage::Binary(data.into())).await
    }

    pub async fn ping(&mut self, payload: impl Into<Vec<u8>>) -> Result<(), WsClientError> {
        self.send(WsMessage::Ping(payload.into())).await
    }

    pub async fn close(&mut self, frame: Option<WsCloseFrame>) -> Result<(), WsClientError> {
        self.send(WsMessage::Close(frame)).await
    }
}

/// Read half of a split [`WsConnection`].
pub struct WsReceiver {
    stream: SplitStream<InnerWsStream>,
}

impl WsReceiver {
    pub async fn recv(&mut self) -> Option<Result<WsMessage, WsClientError>> {
        while let Some(item) = self.stream.next().await {
            match item {
                Ok(msg) => {
                    if let Some(converted) = WsMessage::from_tungstenite(msg) {
                        return Some(Ok(converted));
                    }
                }
                Err(err) => return Some(Err(WsClientError::from(err))),
            }
        }
        None
    }
}

fn ensure_rustls_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

fn apply_auth_headers(headers: &mut HeaderMap, auth: &WsAuth) -> Result<(), WsClientError> {
    match auth {
        WsAuth::None => Ok(()),
        WsAuth::Basic { username, password } => {
            let credentials = match password {
                Some(pass) => format!("{username}:{pass}"),
                None => format!("{username}:"),
            };
            let encoded = base64::engine::general_purpose::STANDARD.encode(credentials);
            let value = HeaderValue::from_str(&format!("Basic {encoded}")).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: AUTHORIZATION.to_string(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(AUTHORIZATION, value);
            Ok(())
        }
        WsAuth::UserPassword { username, password } => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
            let value = HeaderValue::from_str(&format!("Basic {encoded}")).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: AUTHORIZATION.to_string(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(AUTHORIZATION, value);
            Ok(())
        }
        WsAuth::Bearer { token } => {
            let value = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: AUTHORIZATION.to_string(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(AUTHORIZATION, value);
            Ok(())
        }
        WsAuth::ApiKey {
            key,
            value,
            location: WsApiKeyLocation::Header,
        } => {
            let name = HeaderName::from_str(key).map_err(|err| {
                WsClientError::InvalidHeaderName {
                    name: key.clone(),
                    source: err.to_string(),
                }
            })?;
            let val = HeaderValue::from_str(value).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: key.clone(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(name, val);
            Ok(())
        }
        WsAuth::ApiKey {
            location: WsApiKeyLocation::Query,
            ..
        } => Ok(()),
        WsAuth::OAuth2 {
            access_token,
            header_prefix,
        } => {
            let prefix = header_prefix.as_deref().unwrap_or("Bearer");
            let value = HeaderValue::from_str(&format!("{prefix} {access_token}")).map_err(
                |err| WsClientError::InvalidHeaderValue {
                    name: AUTHORIZATION.to_string(),
                    source: err.to_string(),
                },
            )?;
            headers.insert(AUTHORIZATION, value);
            Ok(())
        }
        WsAuth::CustomHeader { name, value } => {
            let header_name = HeaderName::from_str(name).map_err(|err| {
                WsClientError::InvalidHeaderName {
                    name: name.clone(),
                    source: err.to_string(),
                }
            })?;
            let header_value = HeaderValue::from_str(value).map_err(|err| {
                WsClientError::InvalidHeaderValue {
                    name: name.clone(),
                    source: err.to_string(),
                }
            })?;
            headers.insert(header_name, header_value);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    #[tokio::test]
    async fn test_ws_rejects_http_scheme() {
        let client = WsClient::new();
        let req = WsRequest::new("https://example.com/socket");
        let err = client.connect(&req).await.err().unwrap();
        assert!(matches!(err, WsClientError::UnsupportedScheme(s) if s == "https"));
    }

    #[tokio::test]
    async fn test_wss_does_not_panic_without_preinstalled_crypto_provider() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (_tcp, _) = listener.accept().await.unwrap();
        });

        let client = WsClient::new();
        let req = WsRequest::new(format!("wss://{addr}/socket"))
            .with_connect_timeout(Duration::from_secs(3));
        let result = client.connect(&req).await;
        assert!(result.is_err());
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_ws_loopback_echo_and_split() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_hdr_async(tcp, |req: &Request, mut resp: Response| {
                assert_eq!(
                    req.headers().get(AUTHORIZATION).unwrap(),
                    "Bearer secret-token"
                );
                assert_eq!(req.headers().get("x-test").unwrap(), "42");
                resp.headers_mut().insert(
                    SEC_WEBSOCKET_PROTOCOL,
                    HeaderValue::from_static("chat.v1"),
                );
                Ok(resp)
            })
            .await
            .unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if msg.is_close() {
                    let _ = ws.close(None).await;
                    break;
                }
                ws.send(msg).await.unwrap();
            }
        });

        let client = WsClient::new();
        let req = WsRequest::new(format!("ws://{addr}/chat"))
            .with_auth(WsAuth::Bearer {
                token: "secret-token".into(),
            })
            .try_with_header("X-Test", "42")
            .unwrap()
            .with_subprotocol("chat.v1");

        let conn = client.connect(&req).await.unwrap();
        assert_eq!(conn.response_status, StatusCode::SWITCHING_PROTOCOLS);
        assert_eq!(conn.negotiated_subprotocol.as_deref(), Some("chat.v1"));

        let (mut tx, mut rx) = conn.split();
        tx.send_text("hello ws").await.unwrap();
        let echoed = rx.recv().await.unwrap().unwrap();
        assert_eq!(echoed, WsMessage::Text("hello ws".into()));

        tx.send_json(&serde_json::json!({ "ping": 1 })).await.unwrap();
        let echoed_json = rx.recv().await.unwrap().unwrap();
        assert_eq!(
            echoed_json.as_json().unwrap(),
            serde_json::json!({ "ping": 1 })
        );

        tx.close(Some(WsCloseFrame::normal("bye"))).await.unwrap();
        server.await.unwrap();
    }
}
