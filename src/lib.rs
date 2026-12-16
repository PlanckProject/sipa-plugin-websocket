pub mod client;
pub mod error;
pub mod plugin;
pub mod request;
pub mod types;

#[path = "../ui/mod.rs"]
pub mod ui;

pub use client::{WsClient, WsClientConfig, WsConnection, WsReceiver, WsSender};
pub use error::WsClientError;
pub use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
pub use plugin::WebSocketPlugin;
pub use request::WsRequest;
pub use types::{
    WsApiKeyLocation, WsAuth, WsCloseCode, WsCloseFrame, WsMessage, WsProtocolConfig,
};
