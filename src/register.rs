//! `POST /register`: the registration, once, which connects to the server.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use diverge_sdk::container_proxy::inside::register::request::Request;
use diverge_sdk::container_proxy::inside::register::response::Response;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::arguments::Arguments;
use crate::state::{Registered, Shared};
use crate::upstream::{self, Upstream};

/// Held while a registration runs, so a second waits for the first.
static REGISTERING: Mutex<()> = Mutex::const_new(());

/// `POST /register`. The rules:
///
/// 1. Arguments that are not [`Arguments`], or that cannot be sent, are
///    `400`, with why.
/// 2. A second registration is `409`, whatever it carries.
/// 3. The server is connected to. One that cannot be is `400`, with what
///    it answered, so the tool does not start. One that names itself
///    nothing is the same: an agent sees its tools under its name.
/// 4. Otherwise `200`, asking for nothing. A tool declares no tools.
pub async fn register(State(state): State<Shared>, Json(request): Json<Request>) -> Result<(StatusCode, Json<Response>), (StatusCode, Json<Value>)> {
    let refused = |kind: &str, why: String| (StatusCode::BAD_REQUEST, Json(json!({ "kind": kind, "error": why })));
    // Rule 1.
    let arguments: Arguments = serde_json::from_value(request.arguments.clone()).map_err(|error| refused("arguments", error.to_string()))?;
    let server = arguments.checked().map_err(|why| refused("arguments", why))?;
    // Rule 2.
    let _registering = REGISTERING.lock().await;
    if state.registered.get().is_some() {
        return Err((StatusCode::CONFLICT, Json(json!({ "kind": "registered", "error": "already registered, and it never changes" }))));
    }
    // Rule 3.
    let connection = upstream::connect(&server, state.peers.clone()).await.map_err(|why| refused("server", why))?;
    let Some(info) = connection.info().filter(|info| info.server_info.as_ref().is_some_and(|server| !server.name.is_empty())) else {
        return Err(refused("server", format!("the MCP server at {} names itself nothing, and its tools are seen under its name", server.url)));
    };
    let _ = state.registered.set(Registered { server, info, upstream: Upstream::new(connection) });
    // Rule 4.
    Ok((StatusCode::OK, Json(Response { dependencies: Vec::new(), permissions: Vec::new() })))
}
