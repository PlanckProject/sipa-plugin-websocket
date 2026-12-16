use std::fmt;

/// Errors returned by [`super::WsClient`] and [`super::WsConnection`].
#[derive(Debug)]
pub enum WsClientError {
    InvalidUrl(String),
    UnsupportedScheme(String),
    InvalidHeaderName { name: String, source: String },
    InvalidHeaderValue { name: String, source: String },
    Serialization(String),
    Timeout(String),
    ConnectionClosed,
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
}

impl fmt::Display for WsClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl(msg) => write!(f, "invalid WebSocket URL: {msg}"),
            Self::UnsupportedScheme(scheme) => {
                write!(f, "unsupported WebSocket scheme '{scheme}' (expected ws or wss)")
            }
            Self::InvalidHeaderName { name, source } => {
                write!(f, "invalid header name '{name}': {source}")
            }
            Self::InvalidHeaderValue { name, source } => {
                write!(f, "invalid header value for '{name}': {source}")
            }
            Self::Serialization(msg) => write!(f, "serialization error: {msg}"),
            Self::Timeout(msg) => write!(f, "WebSocket operation timed out: {msg}"),
            Self::ConnectionClosed => write!(f, "WebSocket connection is closed"),
            Self::WebSocket(err) => write!(f, "WebSocket error: {err}"),
        }
    }
}

impl std::error::Error for WsClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::WebSocket(err) => Some(err),
            _ => None,
        }
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for WsClientError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(err))
    }
}
