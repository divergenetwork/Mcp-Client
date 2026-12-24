//! The MCP server at `/mcp`: the server the template names, served to the
//! agent that has the tool.
//!
//! The rules:
//!
//! 1. **It is that server, by its own name.** It says of itself what the
//!    server said when first connected to: its name, its version and its
//!    instructions, so an agent sees its tools as `<its name>_<tool>`. It
//!    offers of the server's capabilities its tools, its resources and
//!    each one's list-changed notification, where the server has them
//!    ([`upstream::offered`]), and nothing else.
//! 2. **Every request is the server's**, asked of it and answered as it
//!    answers, its errors included.
//! 3. **Who in Diverge is calling is not sent on**: Diverge's attestation
//!    is taken out of what is forwarded, and the template's `meta` set in
//!    its place, as on everything sent to the server
//!    ([`upstream`](crate::upstream)).
//! 4. **A request that found the connection closed** is asked once more on
//!    a new one where it is a list or a read, and never where it is a call,
//!    which the server may have run.
//! 5. **Every session and listen stream is told** when the server's lists
//!    change ([`Peers`](crate::peers::Peers)), and ends when the server's
//!    connection closes: a listen stream fails, saying so, and a session is
//!    closed. A listen opened after is on a new connection, or fails where
//!    none can be made.

use std::future::Future;

use rmcp::model::{CallToolRequestParams, CallToolResponse, Implementation, ListResourceTemplatesResult, ListResourcesResult, ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse, RequestMetaObject, ServerCapabilities, ServerConfig, SubscriptionFilter};
use rmcp::service::{NotificationContext, Peer, RequestContext, ServiceError, SubscriptionContext};
use rmcp::transport::common::http_header::HEADER_SESSION_ID;
use rmcp::transport::streamable_http_server::session::SessionId;
use rmcp::{ErrorData, RoleClient, RoleServer, ServerHandler};
use serde_json::{Map, Value};

use crate::NAME;
use crate::upstream;
use crate::state::Shared;

/// The MCP server, over the state every session shares.
#[derive(Clone)]
pub struct Server(pub Shared);

/// Rule 3: a request's `_meta` less Diverge's attestation, with each
/// member of the template's `meta` in place of one of the same name, and
/// none at all where nothing is left in it.
fn prepared(meta: &mut Option<RequestMetaObject>, template: &Map<String, Value>) {
    let held = meta.get_or_insert_with(RequestMetaObject::default);
    held.0.0.remove(diverge_sdk::shared::mcp::KEY);
    for (name, value) in template {
        held.0.0.insert(name.clone(), value.clone());
    }
    if held.0.0.is_empty() {
        *meta = None;
    }
}

/// What the server's failure is, said to the caller: its own MCP error as
/// it gave it, or why it could not be asked.
fn answered(error: ServiceError) -> ErrorData {
    match error {
        ServiceError::McpError(error) => error,
        other => ErrorData::internal_error(format!("the MCP server could not be asked: {other}"), None),
    }
}

impl Server {
    /// The template's `meta`: none before the registration.
    fn template(&self) -> Map<String, Value> {
        self.0.registered.get().map(|registered| registered.server.meta.clone()).unwrap_or_default()
    }

    /// Ask the server, rules 2 and 4: `again` where the request may be
    /// asked once more on a new connection.
    async fn ask<T, F, Asked>(&self, again: bool, mut asking: F) -> Result<T, ErrorData>
    where
        F: FnMut(Peer<RoleClient>) -> Asked,
        Asked: Future<Output = Result<T, ServiceError>>,
    {
        let Some(registered) = self.0.registered.get() else {
            return Err(ErrorData::internal_error("the tool is not registered yet, so it has no server to ask", None));
        };
        let reached = |why: String| ErrorData::internal_error(why, None);
        let peer = registered.upstream.peer(&registered.server, &self.0.peers).await.map_err(reached)?;
        match asking(peer.clone()).await {
            Ok(answer) => Ok(answer),
            Err(_) if again && peer.is_transport_closed() => {
                let peer = registered.upstream.peer(&registered.server, &self.0.peers).await.map_err(reached)?;
                asking(peer).await.map_err(answered)
            }
            Err(error) => Err(answered(error)),
        }
    }
}

impl ServerHandler for Server {
    /// Rule 1.
    fn get_info(&self) -> ServerConfig {
        let Some(registered) = self.0.registered.get() else {
            return ServerConfig::new(ServerCapabilities::default()).with_server_info(Implementation::new(NAME, env!("CARGO_PKG_VERSION")));
        };
        let info = &registered.info;
        let capabilities = upstream::offered(&info.capabilities);
        let identity = info.server_info.clone().unwrap_or_else(|| Implementation::new(NAME, env!("CARGO_PKG_VERSION")));
        let config = ServerConfig::new(capabilities).with_server_info(identity);
        match &info.instructions {
            Some(instructions) => config.with_instructions(instructions.clone()),
            None => config,
        }
    }

    /// Rule 5: a session of 2025-11-25 or before, kept to be told, by its
    /// id, to be closed when the server's connection closes.
    async fn on_initialized(&self, context: NotificationContext<RoleServer>) {
        let session = context.extensions.get::<axum::http::request::Parts>().and_then(|parts| parts.headers.get(HEADER_SESSION_ID)).and_then(|value| value.to_str().ok()).map(SessionId::from);
        self.0.peers.insert(context.peer, session).await;
    }

    /// Rule 5 on 2026-07-28: whatever is asked for is accepted, and rmcp
    /// trims it to what [`get_info`](Self::get_info) advertises.
    fn accepted_subscription_filter(&self, requested: &SubscriptionFilter) -> Option<SubscriptionFilter> {
        Some(requested.clone())
    }

    /// One listen stream, on the server's connection, for as long as both
    /// are open: rule 5.
    async fn listen(&self, context: SubscriptionContext) -> Result<(), ErrorData> {
        let Some(registered) = self.0.registered.get() else {
            return Err(ErrorData::internal_error("the tool is not registered yet, so it has no server to listen to", None));
        };
        let mut ended = registered.upstream.ended(&registered.server, &self.0.peers).await.map_err(|why| ErrorData::internal_error(why, None))?;
        let id = self.0.peers.listen(context.sink().clone()).await;
        let outcome = tokio::select! {
            () = context.cancelled() => Ok(()),
            _ = ended.wait_for(|ended| *ended) => Err(ErrorData::internal_error("the MCP server's connection closed, and its notifications with it", None)),
        };
        self.0.peers.unlisten(id).await;
        outcome
    }

    async fn list_tools(&self, request: Option<PaginatedRequestParams>, _context: RequestContext<RoleServer>) -> Result<ListToolsResult, ErrorData> {
        let request = request.map(|mut request| {
            prepared(&mut request.meta, &self.template());
            request
        });
        self.ask(true, |peer| {
            let request = request.clone();
            async move { peer.list_tools(request).await }
        })
        .await
    }

    async fn call_tool(&self, mut request: CallToolRequestParams, _context: RequestContext<RoleServer>) -> Result<CallToolResponse, ErrorData> {
        prepared(&mut request.meta, &self.template());
        self.ask(false, |peer| {
            let request = request.clone();
            async move { peer.call_tool_once(request).await }
        })
        .await
    }

    async fn list_resources(&self, request: Option<PaginatedRequestParams>, _context: RequestContext<RoleServer>) -> Result<ListResourcesResult, ErrorData> {
        let request = request.map(|mut request| {
            prepared(&mut request.meta, &self.template());
            request
        });
        self.ask(true, |peer| {
            let request = request.clone();
            async move { peer.list_resources(request).await }
        })
        .await
    }

    async fn list_resource_templates(&self, request: Option<PaginatedRequestParams>, _context: RequestContext<RoleServer>) -> Result<ListResourceTemplatesResult, ErrorData> {
        let request = request.map(|mut request| {
            prepared(&mut request.meta, &self.template());
            request
        });
        self.ask(true, |peer| {
            let request = request.clone();
            async move { peer.list_resource_templates(request).await }
        })
        .await
    }

    async fn read_resource(&self, mut request: ReadResourceRequestParams, _context: RequestContext<RoleServer>) -> Result<ReadResourceResponse, ErrorData> {
        prepared(&mut request.meta, &self.template());
        self.ask(true, |peer| {
            let request = request.clone();
            async move { peer.read_resource_once(request).await }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use rmcp::model::MetaObject;
    use serde_json::json;

    use super::*;

    fn meta(value: serde_json::Value) -> Option<RequestMetaObject> {
        Some(RequestMetaObject(MetaObject(value.as_object().expect("an object").clone())))
    }

    #[test]
    fn diverges_attestation_is_taken_out_and_the_templates_meta_set() {
        let key = diverge_sdk::shared::mcp::KEY;
        let none = Map::new();
        let template = json!({ "tenant": "ours" }).as_object().expect("an object").clone();
        let mut both = meta(json!({ key: { "kind": "agent" }, "progressToken": 7, "tenant": "theirs" }));
        prepared(&mut both, &template);
        assert_eq!(both, meta(json!({ "progressToken": 7, "tenant": "ours" })));
        let mut alone = meta(json!({ key: { "kind": "agent" } }));
        prepared(&mut alone, &none);
        assert_eq!(alone, None);
        let mut absent = None;
        prepared(&mut absent, &template);
        assert_eq!(absent, meta(json!({ "tenant": "ours" })));
        let mut nothing = None;
        prepared(&mut nothing, &none);
        assert_eq!(nothing, None);
    }

    #[test]
    fn the_servers_own_error_is_passed_on_as_it_gave_it() {
        let error = ErrorData::invalid_params("no such tool", None);
        assert_eq!(answered(ServiceError::McpError(error.clone())), error);
        assert!(answered(ServiceError::TransportClosed).message.contains("could not be asked"));
    }
}
