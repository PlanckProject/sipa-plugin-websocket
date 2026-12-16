use std::collections::BTreeMap;
use std::time::Duration;

use sipa_plugin_sdk::{
    ClientPlugin, FieldSpec, FieldType, FieldValue, FormSchema, KERNEL_API_VERSION, OperationKind,
    OperationSpec, Payload, PluginCapability, PluginCategory, PluginError, PluginManifest,
    PluginRequest, PluginResponse, PluginStream, PluginUiDefinition, SelectOption, StreamCommand,
    StreamEvent, ValueMap, async_trait,
};
use tokio::sync::mpsc;

use crate::client::WsClient;
use crate::request::WsRequest;
use crate::types::{WsApiKeyLocation, WsAuth, WsCloseFrame, WsMessage};

/// Built-in / standalone Sipa plugin for WebSocket (`ws://` and `wss://`) connections.
#[derive(Debug, Clone, Default)]
pub struct WebSocketPlugin {
    client: WsClient,
}

impl WebSocketPlugin {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn client(&self) -> &WsClient {
        &self.client
    }
}

#[async_trait]
impl ClientPlugin for WebSocketPlugin {
    fn ui_definition(&self) -> PluginUiDefinition {
        crate::ui::ui_definition()
    }

    async fn update_editor(
        &self,
        update: sipa_plugin_sdk::ui::EditorUpdate,
    ) -> Result<sipa_plugin_sdk::ui::EditorState, PluginError> {
        crate::ui::update_editor(update)
    }

    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "sipa.websocket".into(),
            name: "WebSocket Client".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: "Full-duplex WebSocket client (ws:// and wss://) via tokio-tungstenite"
                .into(),
            category: PluginCategory::WebSocket,
            accent_color: "#10b981".into(),
            capabilities: vec![
                PluginCapability::Streaming,
                PluginCapability::BidirectionalStream,
            ],
            kernel_api_version: KERNEL_API_VERSION,
            operations: vec![OperationSpec {
                id: "connect".into(),
                label: "Connect".into(),
                description: "Open a bidirectional WebSocket session".into(),
                kind: OperationKind::Stream,
                input_schema: FormSchema::new(vec![
                    FieldSpec::new("url", "WebSocket URL", FieldType::Text)
                        .required()
                        .with_placeholder("wss://echo.websocket.org"),
                    FieldSpec::new(
                        "subprotocols",
                        "Subprotocols (comma-separated)",
                        FieldType::Text,
                    ),
                    FieldSpec::new("headers", "Handshake Headers", FieldType::KeyValueList),
                    FieldSpec::new("query_params", "Query Parameters", FieldType::KeyValueList),
                ]),
            }],
        }
    }

    fn connection_schema(&self) -> FormSchema {
        FormSchema::new(vec![
            FieldSpec::new(
                "auth_type",
                "Auth Type",
                FieldType::Select {
                    options: vec![
                        SelectOption::new("none", "None"),
                        SelectOption::new("basic", "Basic / User & Password"),
                        SelectOption::new("bearer", "Bearer Token"),
                        SelectOption::new("api_key", "API Key"),
                        SelectOption::new("oauth2", "OAuth 2.0"),
                        SelectOption::new("custom_header", "Custom Header"),
                    ],
                },
            )
            .with_default(FieldValue::Text("none".into())),
            FieldSpec::new("auth_username", "Username / Key", FieldType::Text),
            FieldSpec::new("auth_secret", "Password / Token / Value", FieldType::Secret),
            FieldSpec::new(
                "auth_api_key_location",
                "API Key Location",
                FieldType::Select {
                    options: vec![
                        SelectOption::new("header", "Header"),
                        SelectOption::new("query", "Query"),
                    ],
                },
            )
            .with_default(FieldValue::Text("header".into())),
            FieldSpec::new(
                "connect_timeout_ms",
                "Connect Timeout (ms)",
                FieldType::Number,
            )
            .with_default(FieldValue::Number(10_000.0)),
        ])
    }

    async fn execute(&self, request: PluginRequest) -> Result<PluginResponse, PluginError> {
        Err(PluginError::UnsupportedOperation(format!(
            "WebSocket plugin uses open_stream() instead of execute() for '{}'",
            request.operation_id
        )))
    }

    async fn open_stream(&self, request: PluginRequest) -> Result<PluginStream, PluginError> {
        if request.operation_id != "connect" {
            return Err(PluginError::UnsupportedOperation(request.operation_id));
        }

        let ws_req = build_ws_request(&request.connection, &request.params)?;
        let conn = self
            .client
            .connect(&ws_req)
            .await
            .map_err(|err| PluginError::ConnectionFailed(err.to_string()))?;

        let mut connect_meta = BTreeMap::new();
        connect_meta.insert("status".into(), conn.response_status.as_u16().to_string());
        connect_meta.insert("url".into(), conn.url.clone());
        for (name, value) in &conn.response_headers {
            sipa_plugin_sdk::message::append_metadata(
                &mut connect_meta,
                format!("header.{name}"),
                &String::from_utf8_lossy(value.as_bytes()),
            );
        }
        if let Some(sub) = &conn.negotiated_subprotocol {
            connect_meta.insert("subprotocol".into(), sub.clone());
        }

        let (mut ws_tx, mut ws_rx) = conn.split();
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<StreamCommand>(64);
        let (event_tx, event_rx) = mpsc::channel::<StreamEvent>(64);

        let _ = event_tx
            .send(StreamEvent::Connected {
                metadata: connect_meta,
            })
            .await;

        // Forward incoming WebSocket frames -> StreamEvent
        let event_tx_read = event_tx.clone();
        tokio::spawn(async move {
            while let Some(item) = ws_rx.recv().await {
                match item {
                    Ok(WsMessage::Text(text)) => {
                        let mut metadata = BTreeMap::new();
                        let payload = match serde_json::from_str::<serde_json::Value>(&text) {
                            Ok(json) => {
                                metadata.insert("sipa.presentation.raw-text".into(), text);
                                Payload::Json(json)
                            }
                            Err(_) => Payload::Text(text),
                        };
                        if event_tx_read
                            .send(StreamEvent::Message { metadata, payload })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(WsMessage::Binary(bytes)) => {
                        if event_tx_read
                            .send(StreamEvent::Message {
                                metadata: BTreeMap::new(),
                                payload: Payload::Binary(bytes),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(WsMessage::Close(frame)) => {
                        let _ = event_tx_read
                            .send(StreamEvent::Closed {
                                reason: frame.map(|f| f.reason),
                            })
                            .await;
                        break;
                    }
                    Ok(WsMessage::Ping(_) | WsMessage::Pong(_)) => {}
                    Err(err) => {
                        let _ = event_tx_read
                            .send(StreamEvent::Error {
                                message: err.to_string(),
                            })
                            .await;
                        break;
                    }
                }
            }
            let _ = event_tx_read
                .send(StreamEvent::Closed { reason: None })
                .await;
        });

        // Forward StreamCommand -> outgoing WebSocket frames
        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    StreamCommand::Send { payload, .. } => {
                        let send_res = match payload {
                            Payload::Empty => Ok(()),
                            Payload::Text(t) => ws_tx.send_text(t).await,
                            Payload::Json(v) => ws_tx.send_json(&v).await,
                            Payload::Binary(b) => ws_tx.send_binary(b).await,
                        };
                        if let Err(err) = send_res {
                            let _ = event_tx
                                .send(StreamEvent::Error {
                                    message: err.to_string(),
                                })
                                .await;
                            break;
                        }
                    }
                    StreamCommand::Ping => {
                        if let Err(err) = ws_tx.ping(Vec::new()).await {
                            let _ = event_tx
                                .send(StreamEvent::Error {
                                    message: err.to_string(),
                                })
                                .await;
                            break;
                        }
                    }
                    StreamCommand::Close { reason } => {
                        let frame = reason.map(WsCloseFrame::normal);
                        if let Err(err) = ws_tx.close(frame).await {
                            let _ = event_tx
                                .send(StreamEvent::Error {
                                    message: err.to_string(),
                                })
                                .await;
                        }
                        break;
                    }
                }
            }
        });

        Ok(PluginStream::new(cmd_tx, event_rx))
    }
}

fn build_ws_request(conn: &ValueMap, params: &ValueMap) -> Result<WsRequest, PluginError> {
    let url = params
        .get("url")
        .and_then(FieldValue::as_str)
        .ok_or_else(|| PluginError::InvalidInput("missing 'url'".into()))?;

    let mut req = WsRequest::new(url);

    if let Some(auth_type) = conn.get("auth_type").and_then(FieldValue::as_str) {
        let user = conn
            .get("auth_username")
            .and_then(FieldValue::as_str)
            .unwrap_or_default()
            .to_string();
        let secret = conn
            .get("auth_secret")
            .and_then(FieldValue::as_str)
            .unwrap_or_default()
            .to_string();
        let auth = match auth_type.to_ascii_lowercase().as_str() {
            "none" | "" => WsAuth::None,
            "basic" => WsAuth::UserPassword {
                username: user,
                password: secret,
            },
            "bearer" => WsAuth::Bearer { token: secret },
            "api_key" => WsAuth::ApiKey {
                key: user,
                value: secret,
                location: match conn
                    .get("auth_api_key_location")
                    .and_then(FieldValue::as_str)
                    .unwrap_or("header")
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "header" => WsApiKeyLocation::Header,
                    "query" => WsApiKeyLocation::Query,
                    other => {
                        return Err(PluginError::InvalidInput(format!(
                            "unsupported auth_api_key_location '{other}'"
                        )));
                    }
                },
            },
            "oauth2" => WsAuth::OAuth2 {
                access_token: secret,
                header_prefix: None,
            },
            "custom_header" => WsAuth::CustomHeader {
                name: user,
                value: secret,
            },
            other => {
                return Err(PluginError::InvalidInput(format!(
                    "unsupported auth_type '{other}'"
                )));
            }
        };
        req = req.with_auth(auth);
    }

    if let Some(headers) = params.get("headers").and_then(FieldValue::as_key_values) {
        for (k, v) in headers {
            if k.trim().is_empty() {
                continue;
            }
            req = req
                .try_with_header(k, v)
                .map_err(|err| PluginError::InvalidInput(err.to_string()))?;
        }
    }

    if let Some(query) = params
        .get("query_params")
        .and_then(FieldValue::as_key_values)
    {
        req = req.with_queries(
            query
                .iter()
                .filter(|(key, _)| !key.trim().is_empty())
                .cloned(),
        );
    }

    if let Some(subs) = params.get("subprotocols").and_then(FieldValue::as_str) {
        for proto in subs.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            req = req.with_subprotocol(proto);
        }
    }

    if let Some(ms) = conn.get("connect_timeout_ms").and_then(FieldValue::as_u64) {
        req = req.with_connect_timeout(Duration::from_millis(ms));
    }

    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    #[test]
    fn build_request_supports_http_style_authentication() {
        let params =
            ValueMap::from([("url".into(), FieldValue::Text("wss://example.test".into()))]);
        let mut connection = ValueMap::from([
            ("auth_type".into(), FieldValue::Text("api_key".into())),
            ("auth_username".into(), FieldValue::Text("key".into())),
            ("auth_secret".into(), FieldValue::Text("value".into())),
            (
                "auth_api_key_location".into(),
                FieldValue::Text("Query".into()),
            ),
        ]);
        assert_eq!(
            build_ws_request(&connection, &params).unwrap().auth,
            WsAuth::ApiKey {
                key: "key".into(),
                value: "value".into(),
                location: WsApiKeyLocation::Query,
            }
        );
        connection.insert("auth_type".into(), FieldValue::Text("oauth2".into()));
        assert_eq!(
            build_ws_request(&connection, &params).unwrap().auth,
            WsAuth::OAuth2 {
                access_token: "value".into(),
                header_prefix: None,
            }
        );
        connection.insert("auth_type".into(), FieldValue::Text("custom_header".into()));
        assert_eq!(
            build_ws_request(&connection, &params).unwrap().auth,
            WsAuth::CustomHeader {
                name: "key".into(),
                value: "value".into(),
            }
        );
        connection.insert("auth_type".into(), FieldValue::Text("api_key".into()));
        connection.insert(
            "auth_api_key_location".into(),
            FieldValue::Text("invalid".into()),
        );
        assert!(build_ws_request(&connection, &params).is_err());
    }

    #[test]
    fn empty_header_and_query_rows_are_ignored() {
        let params = ValueMap::from([
            ("url".into(), FieldValue::Text("wss://example.test".into())),
            (
                "headers".into(),
                FieldValue::KeyValues(vec![
                    (" ".into(), "ignored".into()),
                    ("x-test".into(), "value".into()),
                ]),
            ),
            (
                "query_params".into(),
                FieldValue::KeyValues(vec![
                    ("".into(), "ignored".into()),
                    ("q".into(), "value".into()),
                ]),
            ),
        ]);
        let request = build_ws_request(&ValueMap::new(), &params).unwrap();
        assert_eq!(request.headers["x-test"], "value");
        assert_eq!(request.query_params, vec![("q".into(), "value".into())]);
    }

    #[tokio::test]
    async fn open_stream_supports_server_push_and_client_send() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(tcp).await.unwrap();
            socket
                .send(Message::Text("server-first".into()))
                .await
                .unwrap();

            while let Some(Ok(message)) = socket.next().await {
                if message.is_close() {
                    break;
                }
                if message.is_text() {
                    socket
                        .send(Message::Text(
                            format!("echo: {}", message.to_text().unwrap()).into(),
                        ))
                        .await
                        .unwrap();
                }
            }
        });

        let plugin = WebSocketPlugin::new();
        let mut request = PluginRequest::new("connect");
        request.params.insert(
            "url".into(),
            FieldValue::Text(format!("ws://{addr}/socket")),
        );
        let mut stream = plugin.open_stream(request).await.unwrap();

        assert!(matches!(
            stream.rx.recv().await,
            Some(StreamEvent::Connected { .. })
        ));
        assert_eq!(
            stream.rx.recv().await,
            Some(StreamEvent::Message {
                metadata: BTreeMap::new(),
                payload: Payload::Text("server-first".into()),
            })
        );

        stream
            .tx
            .send(StreamCommand::Send {
                metadata: BTreeMap::new(),
                payload: Payload::Text("client-message".into()),
            })
            .await
            .unwrap();

        assert_eq!(
            stream.rx.recv().await,
            Some(StreamEvent::Message {
                metadata: BTreeMap::new(),
                payload: Payload::Text("echo: client-message".into()),
            })
        );

        stream
            .tx
            .send(StreamCommand::Close {
                reason: Some("test complete".into()),
            })
            .await
            .unwrap();
        server.await.unwrap();
    }
}
