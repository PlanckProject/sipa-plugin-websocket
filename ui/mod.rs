use sipa_plugin_sdk::{FieldValue, PluginRequest, PluginUiDefinition, ValueMap};

use serde_json::json;
use sipa_plugin_sdk::ui::{EditorState, EditorUpdate, InteractiveEditor, editor_rows};

/// Returns the Slint UI package owned by the WebSocket plugin.
pub fn ui_definition() -> PluginUiDefinition {
    PluginUiDefinition::slint("sipa.websocket", "WebSocketPluginView", include_str!("websocket_view.slint"))
        .with_interactive_editor(InteractiveEditor {
            assets: [
            ("icons/plus.svg".into(), include_str!("icons/plus.svg").into()),
            ("icons/save.svg".into(), include_str!("icons/save.svg").into()),
            ("icons/send.svg".into(), include_str!("icons/send.svg").into()),
            ("icons/trash.svg".into(), include_str!("icons/trash.svg").into()),
            ].into(),
            display_order: 1,
            details_label: "Handshake".into(),
            count_details: false,
            dump_note: "Plugin metadata · Received payload bytes in order".into(),
        })
}

pub(crate) fn update_editor(update: EditorUpdate) -> Result<EditorState, sipa_plugin_sdk::PluginError> {
    let mut state = update.resolve(WsTabState::from_plugin_request)?;
    if let Some(event) = update.event {
        match event.name.as_str() {
            "subprotocols-changed" => state.subprotocols = event.text(0),
            "auth-type-changed" => state.auth_type = event.text(0),
            "auth-username-changed" => state.auth_username = event.text(0),
            "auth-secret-changed" => state.auth_secret = event.text(0),
            "auth-location-changed" => state.auth_location = event.text(0),
            "connect-timeout-changed" => state.connect_timeout = event.text(0),
            "url-changed" => state.set_url(event.text(0)),
            "add-header" => { state.add_header(&event.text(0)); }
            "update-header-key" | "update-header-value" | "remove-header" => event.edit_pairs(&mut state.headers),
            "add-query-param" => event.edit_pairs(&mut state.query_params),
            "update-query-key" | "update-query-value" | "remove-query-param" => {
                event.edit_pairs(&mut state.query_params);
                state.sync_url_from_query();
            }
            _ => {}
        }
    }
    let properties = json!({
        "subprotocols": state.subprotocols,
        "auth-type": state.auth_type,
        "auth-username": state.auth_username,
        "auth-secret": state.auth_secret,
        "auth-location": state.auth_location,
        "connect-timeout": state.connect_timeout,
        "url": state.url,
        "headers": editor_rows(&state.headers),
        "query-params": editor_rows(&state.query_params),
        "has-authorization-header": state.has_authorization_header(),
        "has-user-agent-header": state.has_user_agent_header(),
    });
    EditorState::new(state.to_plugin_request(), state, properties)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WsTabState {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub query_params: Vec<(String, String)>,
    pub subprotocols: String,
    pub auth_type: String,
    pub auth_username: String,
    pub auth_secret: String,
    pub auth_location: String,
    pub connect_timeout: String,
}

impl Default for WsTabState {
    fn default() -> Self {
        Self {
            url: String::new(),
            headers: Vec::new(),
            query_params: Vec::new(),
            subprotocols: String::new(),
            auth_type: "None".into(),
            auth_username: String::new(),
            auth_secret: String::new(),
            auth_location: "Header".into(),
            connect_timeout: "10000".into(),
        }
    }
}

impl WsTabState {
    pub fn from_plugin_request(request: &PluginRequest) -> Self {
        let text = |map: &ValueMap, key: &str| {
            map.get(key)
                .and_then(FieldValue::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let pairs = |map: &ValueMap, key: &str| {
            map.get(key)
                .and_then(FieldValue::as_key_values)
                .map(ToOwned::to_owned)
                .unwrap_or_default()
        };

        let mut url = text(&request.params, "url");
        let mut query_params = parse_query_from_url(&url);
        let saved_query = pairs(&request.params, "query_params");
        if !saved_query.is_empty() {
            query_params.extend(saved_query);
            url = rebuild_url_with_query(&url, &query_params);
        }

        Self {
            url,
            headers: pairs(&request.params, "headers"),
            query_params,
            subprotocols: text(&request.params, "subprotocols"),
            auth_type: match text(&request.connection, "auth_type").as_str() {
                "basic" => "Basic",
                "bearer" => "Bearer",
                "api_key" => "API Key",
                "oauth2" => "OAuth 2.0",
                "custom_header" => "Custom Header",
                _ => "None",
            }
            .into(),
            auth_username: text(&request.connection, "auth_username"),
            auth_secret: text(&request.connection, "auth_secret"),
            auth_location: if text(&request.connection, "auth_api_key_location")
                .eq_ignore_ascii_case("query")
            {
                "Query"
            } else {
                "Header"
            }
            .into(),
            connect_timeout: request
                .connection
                .get("connect_timeout_ms")
                .and_then(FieldValue::as_u64)
                .map(|ms| ms.to_string())
                .unwrap_or_else(|| "10000".into()),
        }
    }

    pub fn to_plugin_request(&self) -> PluginRequest {
        let mut request = PluginRequest::new("connect");
        let effective_url = if self.query_params.iter().any(|(k, _)| !k.trim().is_empty()) {
            strip_query_from_url(&self.url)
        } else {
            self.url.clone()
        };
        request
            .params
            .insert("url".into(), FieldValue::Text(effective_url));
        request.params.insert(
            "headers".into(),
            FieldValue::KeyValues(self.headers.clone()),
        );
        request.params.insert(
            "query_params".into(),
            FieldValue::KeyValues(self.query_params.clone()),
        );
        request.params.insert(
            "subprotocols".into(),
            FieldValue::Text(self.subprotocols.clone()),
        );
        request.connection.insert(
            "auth_type".into(),
            FieldValue::Text(
                match self.auth_type.as_str() {
                    "Basic" => "basic",
                    "Bearer" => "bearer",
                    "API Key" => "api_key",
                    "OAuth 2.0" => "oauth2",
                    "Custom Header" => "custom_header",
                    _ => "none",
                }
                .into(),
            ),
        );
        request.connection.insert(
            "auth_username".into(),
            FieldValue::Text(self.auth_username.clone()),
        );
        request.connection.insert(
            "auth_secret".into(),
            FieldValue::Text(self.auth_secret.clone()),
        );
        request.connection.insert(
            "auth_api_key_location".into(),
            FieldValue::Text(self.auth_location.clone()),
        );
        if let Ok(ms) = self.connect_timeout.trim().parse::<u64>() {
            request
                .connection
                .insert("connect_timeout_ms".into(), FieldValue::Number(ms as f64));
        }
        request
    }

    pub fn set_url(&mut self, url: String) {
        self.query_params = parse_query_from_url(&url);
        self.url = url;
    }

    pub fn sync_url_from_query(&mut self) {
        self.url = rebuild_url_with_query(&self.url, &self.query_params);
    }

    /// Adds a handshake header unless it is a singleton header already present.
    pub fn add_header(&mut self, preset: &str) -> bool {
        let singleton = matches!(
            preset.trim().to_ascii_lowercase().as_str(),
            "authorization" | "user-agent"
        );
        if singleton
            && self
                .headers
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case(preset))
        {
            return false;
        }
        self.headers.push((preset.to_string(), String::new()));
        true
    }

    pub fn has_authorization_header(&self) -> bool {
        self.headers
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("authorization"))
    }

    pub fn has_user_agent_header(&self) -> bool {
        self.headers
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("user-agent"))
    }
}

fn parse_query_from_url(url: &str) -> Vec<(String, String)> {
    let before_frag = url.split_once('#').map_or(url, |(head, _)| head);
    let Some((_, query)) = before_frag.split_once('?') else {
        return Vec::new();
    };
    if query.is_empty() {
        return Vec::new();
    }
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| match part.split_once('=') {
            Some((k, v)) => (percent_decode_query(k), percent_decode_query(v)),
            None => (percent_decode_query(part), String::new()),
        })
        .collect()
}

fn strip_query_from_url(url: &str) -> String {
    let (before_frag, frag) = match url.split_once('#') {
        Some((head, f)) => (head, Some(f)),
        None => (url, None),
    };
    let base = before_frag.split_once('?').map_or(before_frag, |(b, _)| b);
    match frag {
        Some(f) => format!("{base}#{f}"),
        None => base.to_string(),
    }
}

fn rebuild_url_with_query(current_url: &str, params: &[(String, String)]) -> String {
    let (before_frag, frag) = match current_url.split_once('#') {
        Some((head, f)) => (head, Some(f)),
        None => (current_url, None),
    };
    let base = before_frag.split_once('?').map_or(before_frag, |(b, _)| b);
    let pairs: Vec<String> = params
        .iter()
        .filter(|(k, v)| !k.is_empty() || !v.is_empty())
        .map(|(k, v)| {
            let (ek, ev) = (percent_encode_query(k), percent_encode_query(v));
            if ev.is_empty() {
                ek
            } else {
                format!("{ek}={ev}")
            }
        })
        .collect();

    let mut out = base.to_string();
    if !pairs.is_empty() {
        out.push('?');
        out.push_str(&pairs.join("&"));
    }
    if let Some(f) = frag {
        out.push('#');
        out.push_str(f);
    }
    out
}

fn percent_decode_query(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_encode_query(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_editor_round_trips_without_duplicate_parameters() {
        let mut old = PluginRequest::new("connect");
        old.params.insert(
            "url".into(),
            FieldValue::Text("wss://example.test/socket?one=1".into()),
        );
        old.params.insert(
            "query_params".into(),
            FieldValue::KeyValues(vec![("two".into(), "a b".into())]),
        );
        let mut state = WsTabState::from_plugin_request(&old);
        assert_eq!(
            state.query_params,
            vec![("one".into(), "1".into()), ("two".into(), "a b".into())]
        );
        state.query_params[0].1 = "2".into();
        state.sync_url_from_query();
        assert!(state.url.contains("one=2"));
        let saved = state.to_plugin_request();
        assert_eq!(
            saved.params["url"].as_str(),
            Some("wss://example.test/socket")
        );
        let restored = WsTabState::from_plugin_request(&saved);
        assert_eq!(restored.query_params, state.query_params);
        assert_eq!(restored.url, state.url);
        state.set_url("wss://example.test/socket?new=value".into());
        assert_eq!(state.query_params, vec![("new".into(), "value".into())]);
    }

    #[test]
    fn auth_editor_round_trips_supported_types() {
        for auth in [
            "None",
            "Basic",
            "Bearer",
            "API Key",
            "OAuth 2.0",
            "Custom Header",
        ] {
            let state = WsTabState {
                auth_type: auth.into(),
                auth_location: "Query".into(),
                auth_username: "name".into(),
                auth_secret: "secret".into(),
                ..Default::default()
            };
            let restored = WsTabState::from_plugin_request(&state.to_plugin_request());
            assert_eq!(restored.auth_type, auth);
            assert_eq!(restored.auth_location, "Query");
            assert_eq!(restored.auth_username, "name");
            assert_eq!(restored.auth_secret, "secret");
        }
    }

    #[test]
    fn ui_definition_exports_websocket_view() {
        let def = ui_definition();
        assert_eq!(def.plugin_id, "sipa.websocket");
        assert_eq!(def.component_name(), "WebSocketPluginView");
        assert!(
            def.slint_source()
                .contains("export component WebSocketPluginView")
        );
    }
}
