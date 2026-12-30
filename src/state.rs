//! What every door of the program shares.

use std::sync::Arc;

use rmcp::model::ServerPeerInfo;
use tokio::sync::OnceCell;

use crate::arguments::Checked;
use crate::peers::Peers;
use crate::upstream::Upstream;

/// The container's own: the server it is, once registered, and who to
/// tell when the server's lists change.
pub struct State {
    /// Every listener here: [`Peers`].
    pub peers: Arc<Peers>,
    /// Set once, by the registration.
    pub registered: OnceCell<Registered>,
}

/// What the registration made.
pub struct Registered {
    /// The server, as the arguments name it.
    pub server: Checked,
    /// What the server said of itself when first connected to: the name
    /// and the capabilities this tool takes for its own.
    pub info: Arc<ServerPeerInfo>,
    /// The connection to it.
    pub upstream: Upstream,
}

impl State {
    /// Before the registration, with whom to tell.
    pub fn new(peers: Peers) -> Self {
        Self { peers: Arc::new(peers), registered: OnceCell::new() }
    }
}

/// The state, shared.
pub type Shared = Arc<State>;
