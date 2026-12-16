use serde::{Deserialize, Serialize};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;

/// Where an API key should be attached during the WebSocket upgrade handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum WsApiKeyLocation {
    #[default]
    Header,
    Query,
}

/// Authentication strategy for a WebSocket upgrade handshake.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WsAuth {
    #[default]
    None,
    Basic {
        username: String,
        password: Option<String>,
    },
    UserPassword {
        username: String,
        password: String,
    },
    Bearer {
        token: String,
    },
    ApiKey {
        key: String,
        value: String,
        location: WsApiKeyLocation,
    },
    OAuth2 {
        access_token: String,
        header_prefix: Option<String>,
    },
    CustomHeader {
        name: String,
        value: String,
    },
}

/// Standard WebSocket close status codes (RFC 6455).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum WsCloseCode {
    #[default]
    Normal,
    Away,
    ProtocolError,
    UnsupportedData,
    InvalidPayload,
    PolicyViolation,
    MessageTooBig,
    MandatoryExtension,
    InternalError,
    ServiceRestart,
    TryAgainLater,
    Custom(u16),
}

impl WsCloseCode {
    pub fn as_u16(self) -> u16 {
        match self {
            Self::Normal => 1000,
            Self::Away => 1001,
            Self::ProtocolError => 1002,
            Self::UnsupportedData => 1003,
            Self::InvalidPayload => 1007,
            Self::PolicyViolation => 1008,
            Self::MessageTooBig => 1009,
            Self::MandatoryExtension => 1010,
            Self::InternalError => 1011,
            Self::ServiceRestart => 1012,
            Self::TryAgainLater => 1013,
            Self::Custom(code) => code,
        }
    }

    pub fn from_u16(code: u16) -> Self {
        match code {
            1000 => Self::Normal,
            1001 => Self::Away,
            1002 => Self::ProtocolError,
            1003 => Self::UnsupportedData,
            1007 => Self::InvalidPayload,
            1008 => Self::PolicyViolation,
            1009 => Self::MessageTooBig,
            1010 => Self::MandatoryExtension,
            1011 => Self::InternalError,
            1012 => Self::ServiceRestart,
            1013 => Self::TryAgainLater,
            other => Self::Custom(other),
        }
    }
}

impl From<WsCloseCode> for CloseCode {
    fn from(code: WsCloseCode) -> Self {
        CloseCode::from(code.as_u16())
    }
}

impl From<CloseCode> for WsCloseCode {
    fn from(code: CloseCode) -> Self {
        Self::from_u16(u16::from(code))
    }
}

/// Payload of a WebSocket close frame.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WsCloseFrame {
    pub code: WsCloseCode,
    pub reason: String,
}

impl WsCloseFrame {
    pub fn new(code: WsCloseCode, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: reason.into(),
        }
    }

    pub fn normal(reason: impl Into<String>) -> Self {
        Self::new(WsCloseCode::Normal, reason)
    }
}

/// A WebSocket frame/message sent or received over a [`super::WsConnection`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WsMessage {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<WsCloseFrame>),
}

impl WsMessage {
    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    pub fn binary(data: impl Into<Vec<u8>>) -> Self {
        Self::Binary(data.into())
    }

    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_json(&self) -> Option<serde_json::Value> {
        match self {
            Self::Text(s) => serde_json::from_str(s).ok(),
            Self::Binary(b) => serde_json::from_slice(b).ok(),
            _ => None,
        }
    }

    pub(crate) fn into_tungstenite(self) -> Message {
        match self {
            Self::Text(text) => Message::Text(text.into()),
            Self::Binary(bytes) => Message::Binary(bytes.into()),
            Self::Ping(bytes) => Message::Ping(bytes.into()),
            Self::Pong(bytes) => Message::Pong(bytes.into()),
            Self::Close(frame) => Message::Close(frame.map(|f| CloseFrame {
                code: f.code.into(),
                reason: f.reason.into(),
            })),
        }
    }

    pub(crate) fn from_tungstenite(msg: Message) -> Option<Self> {
        match msg {
            Message::Text(text) => Some(Self::Text(text.to_string())),
            Message::Binary(bytes) => Some(Self::Binary(bytes.to_vec())),
            Message::Ping(bytes) => Some(Self::Ping(bytes.to_vec())),
            Message::Pong(bytes) => Some(Self::Pong(bytes.to_vec())),
            Message::Close(frame) => Some(Self::Close(frame.map(|f| WsCloseFrame {
                code: f.code.into(),
                reason: f.reason.to_string(),
            }))),
            Message::Frame(_) => None,
        }
    }
}

/// Low-level WebSocket framing and buffer limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsProtocolConfig {
    pub max_message_size: Option<usize>,
    pub max_frame_size: Option<usize>,
    pub write_buffer_size: usize,
    pub max_write_buffer_size: usize,
    pub disable_nagle: bool,
}

impl Default for WsProtocolConfig {
    fn default() -> Self {
        Self {
            max_message_size: Some(64 << 20), // 64 MiB
            max_frame_size: Some(16 << 20),   // 16 MiB
            write_buffer_size: 128 * 1024,    // 128 KiB
            max_write_buffer_size: usize::MAX,
            disable_nagle: true,
        }
    }
}

impl WsProtocolConfig {
    pub(crate) fn to_tungstenite_config(&self) -> WebSocketConfig {
        WebSocketConfig::default()
            .max_message_size(self.max_message_size)
            .max_frame_size(self.max_frame_size)
            .write_buffer_size(self.write_buffer_size)
            .max_write_buffer_size(self.max_write_buffer_size)
    }
}
