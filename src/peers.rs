//! Whom this tool tells that its tool or resource list changed: every MCP
//! session, and every listen stream.
//!
//! The rules:
//!
//! 1. **A session of a version with `initialize`** (2025-11-25 and before)
//!    enters when it initializes, as a peer.
//! 2. **A client of 2026-07-28**, which has no session, enters by opening a
//!    `subscriptions/listen` stream, as that stream's sink, and leaves when
//!    the stream ends.
//! 3. **Every registration first drops each peer whose transport has
//!    closed**, so what is held is the live sessions.
//! 4. **A notification goes to every open peer and every sink, once.** A
//!    peer whose send failed is dropped after the round, and so is a sink
//!    whose stream has closed. A sink that refuses a notification it never
//!    accepted is kept.
//! 5. **When the server's connection closes, every session is closed**,
//!    by its id, and let go ([`Peers::ended`]). A listen stream ends of
//!    itself, on the connection it was opened on
//!    ([`server`](crate::server)).
//!
//! Ported from Guild's, with resources beside tools.

use std::collections::HashMap;

use rmcp::RoleServer;
use rmcp::model::{ResourceListChangedNotification, ServerNotification, ToolListChangedNotification};
use rmcp::service::{Peer, SubscriptionSendError, SubscriptionSink};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::session::{SessionId, SessionManager as _};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Every session and listen stream of this MCP server, each by an
/// id minted when it entered.
#[derive(Default)]
pub struct Peers {
    inner: Mutex<Registry>,
    /// The sessions, to close them by: rule 5. None in a test.
    sessions: Option<Arc<LocalSessionManager>>,
}

#[derive(Default)]
struct Registry {
    peers: HashMap<u64, (Peer<RoleServer>, Option<SessionId>)>,
    sinks: HashMap<u64, SubscriptionSink>,
    next: u64,
}

impl Registry {
    fn mint(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }
}

impl Peers {
    /// Every session and listen stream, the sessions closed by `sessions`.
    pub fn new(sessions: Arc<LocalSessionManager>) -> Self {
        Self { inner: Mutex::default(), sessions: Some(sessions) }
    }

    /// A session's peer, once it has initialized, with its id to close it
    /// by: rules 1, 3 and 5.
    pub async fn insert(&self, peer: Peer<RoleServer>, session: Option<SessionId>) {
        let mut registry = self.inner.lock().await;
        registry.peers.retain(|_, (held, _)| !held.is_transport_closed());
        let id = registry.mint();
        registry.peers.insert(id, (peer, session));
    }

    /// The server's connection closed: every session closed, and let go.
    /// Rule 5.
    pub async fn ended(&self) {
        let sessions: Vec<SessionId> = self.inner.lock().await.peers.drain().filter_map(|(_, (_, session))| session).collect();
        if let Some(manager) = &self.sessions {
            for session in sessions {
                let _ = manager.close_session(&session).await;
            }
        }
    }

    /// A listen stream's sink: its id, to let it go by when the stream
    /// ends. Rule 2.
    pub async fn listen(&self, sink: SubscriptionSink) -> u64 {
        let mut registry = self.inner.lock().await;
        let id = registry.mint();
        registry.sinks.insert(id, sink);
        id
    }

    /// A listen stream ended: rule 2.
    pub async fn unlisten(&self, id: u64) {
        self.inner.lock().await.sinks.remove(&id);
    }

    /// The tool list changed, said to everyone registered: rule 4.
    pub async fn tools_changed(&self) {
        self.broadcast(ServerNotification::ToolListChangedNotification(ToolListChangedNotification::default())).await;
    }

    /// The resource list changed, said to everyone registered: rule 4.
    pub async fn resources_changed(&self) {
        self.broadcast(ServerNotification::ResourceListChangedNotification(ResourceListChangedNotification::default())).await;
    }

    /// One notification, to everyone registered: rule 4.
    async fn broadcast(&self, notification: ServerNotification) {
        let (peers, sinks) = {
            let mut registry = self.inner.lock().await;
            registry.peers.retain(|_, (held, _)| !held.is_transport_closed());
            let peers: Vec<(u64, Peer<RoleServer>)> = registry.peers.iter().map(|(id, (peer, _))| (*id, peer.clone())).collect();
            let sinks: Vec<(u64, SubscriptionSink)> = registry.sinks.iter().map(|(id, sink)| (*id, sink.clone())).collect();
            (peers, sinks)
        };
        let to_peers = peers.into_iter().map(|(id, peer)| {
            let notification = notification.clone();
            async move { peer.send_notification(notification).await.is_err().then_some(id) }
        });
        let to_sinks = sinks.into_iter().map(|(id, sink)| {
            let notification = notification.clone();
            async move { closed(sink.send(notification).await).then_some(id) }
        });
        let (failed, gone) = futures_util::future::join(futures_util::future::join_all(to_peers), futures_util::future::join_all(to_sinks)).await;
        let (failed, gone): (Vec<u64>, Vec<u64>) = (failed.into_iter().flatten().collect(), gone.into_iter().flatten().collect());
        if !failed.is_empty() || !gone.is_empty() {
            let mut registry = self.inner.lock().await;
            for id in failed {
                registry.peers.remove(&id);
            }
            for id in gone {
                registry.sinks.remove(&id);
            }
        }
    }
}

/// Whether a sink's send says its stream is gone: rule 4. A refusal of a
/// notification the stream does not carry is not that.
fn closed(sent: Result<(), SubscriptionSendError>) -> bool {
    match sent {
        Ok(()) => false,
        Err(SubscriptionSendError::UnsupportedNotification(_) | SubscriptionSendError::NotificationNotAccepted(_)) => false,
        Err(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_closed_stream_lets_a_sink_go() {
        assert!(!closed(Ok(())));
        assert!(!closed(Err(SubscriptionSendError::UnsupportedNotification("notifications/progress"))));
        assert!(closed(Err(SubscriptionSendError::SubscriptionClosed)));
    }
}
