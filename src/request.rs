use std::str::FromStr;
use std::time::Duration;

use http::{HeaderMap, HeaderName, HeaderValue};

use super::error::WsClientError;
use super::types::{WsAuth, WsProtocolConfig};

/// Full specification of an outgoing WebSocket connection request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsRequest {
    pub url: String,
    pub auth: WsAuth,
    pub headers: HeaderMap,
    pub query_params: Vec<(String, String)>,
    pub subprotocols: Vec<String>,
    pub connect_timeout: Option<Duration>,
    pub protocol_config: WsProtocolConfig,
    pub user_agent: Option<String>,
}

impl WsRequest {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth: WsAuth::None,
            headers: HeaderMap::new(),
            query_params: Vec::new(),
            subprotocols: Vec::new(),
            connect_timeout: Some(Duration::from_secs(10)),
            protocol_config: WsProtocolConfig::default(),
            user_agent: None,
        }
    }

    pub fn with_auth(mut self, auth: WsAuth) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }

    pub fn try_with_header(mut self, name: &str, value: &str) -> Result<Self, WsClientError> {
        let header_name = HeaderName::from_str(name).map_err(|err| {
            WsClientError::InvalidHeaderName {
                name: name.to_string(),
                source: err.to_string(),
            }
        })?;
        let header_value = HeaderValue::from_str(value).map_err(|err| {
            WsClientError::InvalidHeaderValue {
                name: name.to_string(),
                source: err.to_string(),
            }
        })?;
        self.headers.insert(header_name, header_value);
        Ok(self)
    }

    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers.extend(headers);
        self
    }

    pub fn with_query(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.query_params.push((key.into(), value.into()));
        self
    }

    pub fn with_queries<I, K, V>(mut self, params: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.query_params
            .extend(params.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    pub fn with_subprotocol(mut self, protocol: impl Into<String>) -> Self {
        self.subprotocols.push(protocol.into());
        self
    }

    pub fn with_subprotocols<I, S>(mut self, protocols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.subprotocols
            .extend(protocols.into_iter().map(Into::into));
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    pub fn with_protocol_config(mut self, config: WsProtocolConfig) -> Self {
        self.protocol_config = config;
        self
    }

    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }
}
