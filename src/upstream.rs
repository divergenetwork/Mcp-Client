//! The MCP server the template names, as this tool is its client.
//!
//! The rules:
//!
//! 1. **One connection, over Streamable HTTP**, with the template's headers
//!    on every request.
//! 2. **By `server/discover` first**, on 2026-07-28. Only where the server
//!    answers that with an error, a connection is made again by
//!    `initialize`, which agrees on 2025-11-25 or an earlier version the
//!    server has. Neither connecting is both reasons. What decides is the
//!    server's answer, never a clock.
//! 3. **What is offered is what the server has, of four things**: tools,
//!    resources, and each one's list-changed notification ([`offered`]).
//! 4. **Only those list-changed notifications are told** to every listener
//!    here ([`Peers`]), and only of a list whose changes are offered: on
//!    2025-11-25 and before as they arrive, and on 2026-07-28 on a
//!    `subscriptions/listen` stream for just those, opened again whenever
//!    the server ends it gracefully. Nothing else the server says is told.
//! 5. **A connection that closes ends every notification stream here**,
//!    then and there ([`Peers::ended`]): what follows is the caller's to
//!    decide. A connection found closed is made again for the next
//!    request, a listen stream's among them.
//! 6. **The template's `meta` is set on everything sent to the server**:
//!    on each request and notification, this tool's own among them, every
//!    member in place of one of the same name already there.

use std::sync::Arc;

use std::future::Future;

use rmcp::model::{ClientJsonRpcMessage, GetMeta, JsonRpcMessage, ProtocolVersion, ResourcesCapability, ServerCapabilities, ServerNotification, ServerPeerInfo, SubscriptionFilter, ToolsCapability};
use rmcp::service::{ClientLifecycleMode, NotificationContext, Peer, RunningService, RxJsonRpcMessage, serve_client_with_lifecycle};
use rmcp::transport::{StreamableHttpClientTransport, Transport};
use serde_json::{Map, Value};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ClientHandler, RoleClient};
use tokio::sync::{Mutex, watch};

use crate::arguments::Checked;
use crate::peers::Peers;

/// What this tool offers of the server's capabilities, rule 3: tools,
/// resources, and each one's list-changed notification, each where the
/// server has it, and nothing else.
pub fn offered(server: &ServerCapabilities) -> ServerCapabilities {
    let mut offered = ServerCapabilities::default();
    if let Some(tools) = &server.tools {
        let mut kept = ToolsCapability::default();
        kept.list_changed = tools.list_changed.filter(|changes| *changes);
        offered.tools = Some(kept);
    }
    if let Some(resources) = &server.resources {
        let mut kept = ResourcesCapability::default();
        kept.list_changed = resources.list_changed.filter(|changes| *changes);
        offered.resources = Some(kept);
    }
    offered
}

/// Whether the changes of the tool list are offered: rule 4.
fn tools_change(server: &ServerCapabilities) -> bool {
    offered(server).tools.and_then(|tools| tools.list_changed) == Some(true)
}

/// Whether the changes of the resource list are offered: rule 4.
fn resources_change(server: &ServerCapabilities) -> bool {
    offered(server).resources.and_then(|resources| resources.list_changed) == Some(true)
}

/// This tool, as the server's client: what it does with the server's
/// notifications that are not on a listen stream, rule 4.
#[derive(Clone)]
struct Handler {
    peers: Arc<Peers>,
}

impl ClientHandler for Handler {
    async fn on_tool_list_changed(&self, context: NotificationContext<RoleClient>) {
        if context.peer.peer_info().is_some_and(|info| tools_change(&info.capabilities)) {
            self.peers.tools_changed().await;
        }
    }

    async fn on_resource_list_changed(&self, context: NotificationContext<RoleClient>) {
        if context.peer.peer_info().is_some_and(|info| resources_change(&info.capabilities)) {
            self.peers.resources_changed().await;
        }
    }
}

/// One connection to the server.
pub struct Connection {
    service: RunningService<RoleClient, Handler>,
    /// Whether it has closed: rule 5.
    ended: watch::Receiver<bool>,
}

impl Connection {
    /// The server, to ask.
    pub fn peer(&self) -> Peer<RoleClient> {
        self.service.peer().clone()
    }

    /// What the server said of itself when the connection was made.
    pub fn info(&self) -> Option<Arc<ServerPeerInfo>> {
        self.service.peer().peer_info()
    }

    /// Whether the connection has closed, to be told when it does.
    pub fn ended(&self) -> watch::Receiver<bool> {
        self.ended.clone()
    }
}

/// A transport to the server, rules 1, 5 and 6: `ended` is told when it
/// closes.
fn transport(server: &Checked, ended: watch::Sender<bool>) -> WithMeta<StreamableHttpClientTransport<reqwest::Client>> {
    let config = StreamableHttpClientTransportConfig::with_uri(server.url.as_str()).custom_headers(server.headers.clone());
    WithMeta { inner: StreamableHttpClientTransport::with_client(reqwest::Client::default(), config), meta: server.meta.clone(), ended }
}

/// A transport that sets the template's `meta` on everything it sends,
/// rule 6, and says when it has closed, rule 5: when it has no more to
/// receive. What it receives it passes on as it is.
struct WithMeta<T> {
    inner: T,
    meta: Map<String, Value>,
    ended: watch::Sender<bool>,
}

impl<T: Transport<RoleClient>> Transport<RoleClient> for WithMeta<T> {
    type Error = T::Error;

    fn send(&mut self, mut item: ClientJsonRpcMessage) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        with_meta(&mut item, &self.meta);
        self.inner.send(item)
    }

    fn receive(&mut self) -> impl Future<Output = Option<RxJsonRpcMessage<RoleClient>>> + Send {
        let ended = self.ended.clone();
        let received = self.inner.receive();
        async move {
            let message = received.await;
            if message.is_none() {
                ended.send_replace(true);
            }
            message
        }
    }

    fn close(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.inner.close()
    }
}

/// A request's or a notification's `_meta`, with each member of `meta`
/// in place of one of the same name: rule 6.
pub fn with_meta(message: &mut ClientJsonRpcMessage, meta: &Map<String, Value>) {
    if meta.is_empty() {
        return;
    }
    let held = match message {
        JsonRpcMessage::Request(request) => &mut request.request.get_meta_mut().0.0,
        JsonRpcMessage::Notification(notification) => &mut notification.notification.get_meta_mut().0.0,
        JsonRpcMessage::Response(_) | JsonRpcMessage::Error(_) => return,
    };
    for (name, value) in meta {
        held.insert(name.clone(), value.clone());
    }
}

/// A connection to the server, and its listen stream where it has
/// one: rules 2 and 4.
pub async fn connect(server: &Checked, peers: Arc<Peers>) -> Result<Connection, String> {
    let handler = Handler { peers: peers.clone() };
    let discover = ClientLifecycleMode::Discover { preferred_versions: vec![ProtocolVersion::V_2026_07_28] };
    // Each attempt is its own transport, told its own end: only the one
    // that connects is watched.
    let (ended, watched) = watch::channel(false);
    let (service, ended) = match serve_client_with_lifecycle(handler.clone(), transport(server, ended), discover).await {
        Ok(service) => (service, watched),
        Err(discovered) => {
            let (ended, watched) = watch::channel(false);
            match serve_client_with_lifecycle(handler, transport(server, ended), ClientLifecycleMode::Initialize).await {
                Ok(service) => (service, watched),
                Err(initialized) => return Err(format!("the MCP server at {} could not be connected to. By server/discover: {discovered}. By initialize: {initialized}", server.url)),
            }
        }
    };
    // Rule 5: its end is every notification stream's.
    tokio::spawn({
        let (mut ended, peers) = (ended.clone(), peers.clone());
        async move {
            if ended.wait_for(|ended| *ended).await.is_ok() {
                peers.ended().await;
            }
        }
    });
    let connection = Connection { service, ended };
    if let Some(info) = connection.info().filter(|info| !info.protocol_version.has_initialize()) {
        let (tools, resources) = (tools_change(&info.capabilities), resources_change(&info.capabilities));
        if tools || resources {
            tokio::spawn(listening(connection.peer(), peers, tools, resources));
        }
    }
    Ok(connection)
}

/// Rule 4 on 2026-07-28: the server's list-changed notifications that are
/// offered, `tools` and `resources`, heard on a listen stream for as long
/// as the connection is open.
async fn listening(peer: Peer<RoleClient>, peers: Arc<Peers>, tools: bool, resources: bool) {
    loop {
        let mut filter = SubscriptionFilter::builder();
        if tools {
            filter = filter.tools_list_changed();
        }
        if resources {
            filter = filter.resources_list_changed();
        }
        let filter = filter.build();
        let Ok(mut subscription) = peer.listen(filter).await else {
            return;
        };
        loop {
            match subscription.next().await {
                Ok(Some(ServerNotification::ToolListChangedNotification(_))) if tools => peers.tools_changed().await,
                Ok(Some(ServerNotification::ResourceListChangedNotification(_))) if resources => peers.resources_changed().await,
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        if peer.is_transport_closed() {
            return;
        }
    }
}

/// The server, by one connection held, made again when it is found
/// closed: rule 4.
pub struct Upstream {
    held: Mutex<Option<Connection>>,
}

impl Upstream {
    /// Held, with the first connection, made at registration.
    pub fn new(connection: Connection) -> Self {
        Self { held: Mutex::new(Some(connection)) }
    }

    /// The server to ask: the connection held, or a new one where it is
    /// closed.
    pub async fn peer(&self, server: &Checked, peers: &Arc<Peers>) -> Result<Peer<RoleClient>, String> {
        self.open(server, peers).await.map(|(peer, _)| peer)
    }

    /// Whether the connection asked on has closed, to be told when it
    /// does: of the connection held, or of a new one where it is closed.
    pub async fn ended(&self, server: &Checked, peers: &Arc<Peers>) -> Result<watch::Receiver<bool>, String> {
        self.open(server, peers).await.map(|(_, ended)| ended)
    }

    /// The connection held, or a new one where it is closed: rule 5.
    async fn open(&self, server: &Checked, peers: &Arc<Peers>) -> Result<(Peer<RoleClient>, watch::Receiver<bool>), String> {
        let mut held = self.held.lock().await;
        if let Some(connection) = held.as_ref() {
            let peer = connection.peer();
            if !peer.is_transport_closed() && !*connection.ended.borrow() {
                return Ok((peer, connection.ended()));
            }
        }
        let connection = connect(server, peers.clone()).await?;
        let opened = (connection.peer(), connection.ended());
        *held = Some(connection);
        Ok(opened)
    }
}

#[cfg(test)]
mod tests {
    use rmcp::model::{ClientNotification, ClientRequest, InitializedNotification, ListToolsRequest, RequestId};
    use serde_json::json;

    use super::*;

    fn meta(value: Value) -> Map<String, Value> {
        value.as_object().expect("an object").clone()
    }

    #[test]
    fn the_templates_meta_is_set_on_a_request_in_place_of_its_own() {
        let mut request = ClientJsonRpcMessage::request(ClientRequest::ListToolsRequest(ListToolsRequest::default()), RequestId::Number(1));
        if let JsonRpcMessage::Request(sent) = &mut request {
            sent.request.get_meta_mut().0.0.insert("tenant".to_string(), json!("theirs"));
            sent.request.get_meta_mut().0.0.insert("kept".to_string(), json!(1));
        }
        with_meta(&mut request, &meta(json!({ "tenant": "ours", "added": true })));
        let sent = serde_json::to_value(&request).expect("JSON");
        assert_eq!(sent["params"]["_meta"], json!({ "tenant": "ours", "kept": 1, "added": true }), "{sent}");
    }

    #[test]
    fn the_templates_meta_is_set_on_a_notification() {
        let mut notification = ClientJsonRpcMessage::notification(ClientNotification::InitializedNotification(InitializedNotification::default()));
        with_meta(&mut notification, &meta(json!({ "tenant": "ours" })));
        let sent = serde_json::to_value(&notification).expect("JSON");
        assert_eq!(sent["params"]["_meta"]["tenant"], json!("ours"), "{sent}");
    }

    fn capabilities(value: Value) -> ServerCapabilities {
        serde_json::from_value(value).expect("capabilities")
    }

    #[test]
    fn what_is_offered_is_what_the_server_has_of_four_things() {
        let all = capabilities(json!({ "tools": { "listChanged": true }, "resources": { "listChanged": true, "subscribe": true }, "prompts": { "listChanged": true }, "logging": {}, "completions": {} }));
        assert_eq!(serde_json::to_value(offered(&all)).expect("JSON"), json!({ "tools": { "listChanged": true }, "resources": { "listChanged": true } }));
        let quiet = capabilities(json!({ "tools": {}, "resources": { "listChanged": false } }));
        assert_eq!(serde_json::to_value(offered(&quiet)).expect("JSON"), json!({ "tools": {}, "resources": {} }));
        let tools_only = capabilities(json!({ "tools": { "listChanged": true }, "prompts": {} }));
        assert_eq!(serde_json::to_value(offered(&tools_only)).expect("JSON"), json!({ "tools": { "listChanged": true } }));
        assert_eq!(serde_json::to_value(offered(&capabilities(json!({})))).expect("JSON"), json!({}));
    }

    #[test]
    fn a_change_is_told_only_where_it_is_offered() {
        let tools_changing = capabilities(json!({ "tools": { "listChanged": true }, "resources": {} }));
        assert!(tools_change(&tools_changing) && !resources_change(&tools_changing));
        let neither = capabilities(json!({ "tools": {}, "prompts": { "listChanged": true } }));
        assert!(!tools_change(&neither) && !resources_change(&neither));
    }

    #[test]
    fn no_meta_changes_nothing() {
        let mut request = ClientJsonRpcMessage::request(ClientRequest::ListToolsRequest(ListToolsRequest::default()), RequestId::Number(1));
        let before = serde_json::to_value(&request).expect("JSON");
        with_meta(&mut request, &Map::new());
        assert_eq!(serde_json::to_value(&request).expect("JSON"), before);
    }
}
