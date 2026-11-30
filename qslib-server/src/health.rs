//! Stable process and managed-actor health resource.

use axum::extract::State;
use axum::response::IntoResponse;
use qslib_core::server_api::HealthDto;

use crate::links::Hal;
use crate::state::AppState;

/// This reads actor state only. It must never create a probe SCPI connection.
pub async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let actor = state.service.health();
    Hal::new(HealthDto {
        name: "qslib-server".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        executable_sha256: state.exe_sha256.clone(),
        uptime_s: state.started.elapsed().as_secs(),
        ready: actor.ready,
        generation: actor.generation,
        current_access: actor.current_access,
        last_successful_command: actor.last_successful_command,
        reconnect_count: actor.reconnect_count,
        queue_depth: state.service.queue_depth(),
    })
    .link("self", "/health")
    .link("index", "/api/v1")
}
