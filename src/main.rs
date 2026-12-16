use sipa_plugin_websocket::WebSocketPlugin;

#[tokio::main]
async fn main() -> Result<(), sipa_plugin_sdk::PluginError> {
    sipa_plugin_sdk::serve_stdio(WebSocketPlugin::new()).await
}
