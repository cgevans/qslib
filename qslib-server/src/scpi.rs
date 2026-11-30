//! Isolated one-shot SCPI connections for raw requests.

use std::time::Duration;

use qslib_core::com::{CommandError, QSConnection};
use qslib_core::commands::{AccessLevel, ReceiveOkResponseError};
use qslib_core::parser::ErrorResponse;

use crate::error::ServerError;
use crate::state::AppState;

/// Maximum time to establish the loopback SCPI connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The result of a one-shot command, as the instrument wrote it after the
/// reply's status word and identifier: an OK (or WARNing) reply, or a
/// SCPI-level command error.
pub enum OneShot {
    Ok(String),
    ScpiError(String),
}

/// Connect, elevate, and run `command`.
pub async fn run_oneshot(
    state: &AppState,
    command: &str,
    access: AccessLevel,
    timeout_ms: u64,
) -> Result<OneShot, ServerError> {
    if access > state.max_access {
        return Err(ServerError::forbidden(format!(
            "requested access level {} exceeds --max-access {}",
            String::from(access),
            String::from(state.max_access.clone())
        )));
    }

    let conn = connect(state).await?;
    let result = async {
        // Elevate as needed. A SCPI command error here means the level was refused.
        ensure_access(&conn, &access, state.scpi_password.as_deref())
            .await
            .map_err(|e| map_access_error(&access, e))?;

        let (mut recv, raw) = conn
            .send_command_bytes_with_raw_reply(command.as_bytes())
            .await
            .map_err(|e| ServerError::unavailable(format!("failed to send SCPI command: {e}")))?;

        if let Err(error) = recv
            .get_response_with_timeout(Duration::from_millis(timeout_ms))
            .await
        {
            return Err(map_post_submit_error(error));
        }
        let raw = raw
            .await
            .map_err(|_| ServerError::internal("SCPI reply was not recorded").outcome("unknown"))?;
        Ok(split_reply(&raw))
    }
    .await;

    // Consume the connection so its receive task also terminates.
    conn.close().await;
    result
}

/// Split a final reply line into its kind and the text after the status word
/// and identifier, which is returned as written. Bytes that are not UTF-8
/// become U+FFFD.
fn split_reply(raw: &[u8]) -> OneShot {
    let line = String::from_utf8_lossy(raw);
    let line = line.trim_end_matches(['\r', '\n']);
    let (status, rest) = line.split_once(' ').unwrap_or((line, ""));
    let rest = rest.trim_start_matches(' ');
    let body = rest.split_once(' ').map_or("", |(_ident, body)| body);
    if status.eq_ignore_ascii_case("ERRor") {
        // A parse error reply repeats the previous command before its own
        // error text; see qslib_core::com::parse_error_reply.
        let body = body
            .find("[ParseError] --> ")
            .map_or(body, |start| &body[start..]);
        OneShot::ScpiError(body.to_string())
    } else {
        OneShot::Ok(body.to_string())
    }
}

/// Mark response-side failures as ambiguous after command submission.
fn map_post_submit_error(error: ReceiveOkResponseError) -> ServerError {
    match error {
        ReceiveOkResponseError::Timeout => {
            ServerError::timeout("timed out waiting for SCPI response")
        }
        ReceiveOkResponseError::ConnectionClosed => {
            ServerError::unavailable("SCPI connection closed before response").outcome("unknown")
        }
        error => ServerError::internal(format!("SCPI response error: {error}")).outcome("unknown"),
    }
}

/// Establish the loopback plaintext SCPI connection, with a bounded timeout.
pub async fn connect(state: &AppState) -> Result<QSConnection, ServerError> {
    let host = state.scpi_target.ip().to_string();
    let port = state.scpi_target.port();
    match tokio::time::timeout(CONNECT_TIMEOUT, QSConnection::connect_tcp(&host, port)).await {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(e)) => Err(ServerError::unavailable(format!(
            "cannot connect to SCPI server at {}: {e}",
            state.scpi_target
        ))),
        Err(_) => Err(ServerError::unavailable(format!(
            "timed out connecting to SCPI server at {}",
            state.scpi_target
        ))),
    }
}

#[allow(clippy::result_large_err)]
async fn ensure_access(
    conn: &QSConnection,
    target: &AccessLevel,
    password: Option<&str>,
) -> Result<(), CommandError<ErrorResponse>> {
    if *target == AccessLevel::Guest {
        return Ok(());
    }
    match password {
        Some(pw) => {
            conn.authenticate_and_set_access_level(pw, target.clone())
                .await
        }
        None => conn.set_access_level(target.clone()).await,
    }
}

fn map_access_error(target: &AccessLevel, e: CommandError<ErrorResponse>) -> ServerError {
    match e {
        // The instrument refused the access level (auth required / denied).
        CommandError::CommandError(err) => ServerError::forbidden(format!(
            "access level {} denied: {err}",
            String::from(target.clone())
        )),
        CommandError::ParseResponseError(ReceiveOkResponseError::Timeout) => {
            ServerError::timeout("timed out setting SCPI access level")
        }
        other => ServerError::unavailable(format!("failed to set SCPI access level: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(reply: OneShot) -> (bool, String) {
        match reply {
            OneShot::Ok(text) => (true, text),
            OneShot::ScpiError(text) => (false, text),
        }
    }

    #[test]
    fn replies_are_returned_as_written() {
        assert_eq!(
            text(split_reply(b"OK 3 Closed 007 1.50 \"a b\"\n")),
            (true, "Closed 007 1.50 \"a b\"".to_string())
        );
        assert_eq!(text(split_reply(b"OK 3\n")), (true, String::new()));
        assert_eq!(
            text(split_reply(b"WARNing 3 -x=1 done\r\n")),
            (true, "-x=1 done".to_string())
        );
        assert_eq!(
            text(split_reply(
                b"ERRor 3 [InvalidCommand] --> no such command\n"
            )),
            (false, "[InvalidCommand] --> no such command".to_string())
        );
        assert_eq!(
            text(split_reply(
                b"ERRor 2 ACC Observer [ParseError] --> 3 RET $[1+]\n"
            )),
            (false, "[ParseError] --> 3 RET $[1+]".to_string())
        );
        assert_eq!(
            text(split_reply(b"OK 3 <binary>\xff</binary>\n")),
            (true, "<binary>\u{fffd}</binary>".to_string())
        );
    }

    #[test]
    fn post_submit_response_failures_have_unknown_outcome() {
        let closed = map_post_submit_error(ReceiveOkResponseError::ConnectionClosed);
        assert_eq!(closed.outcome, "unknown");
        assert!(closed.retryable);

        let unexpected = map_post_submit_error(ReceiveOkResponseError::UnexpectedMessage(
            qslib_core::parser::LogMessage {
                topic: "Run".to_string(),
                timestamp: None,
                message: "Starting".to_string(),
            },
        ));
        assert_eq!(unexpected.outcome, "unknown");

        let timeout = map_post_submit_error(ReceiveOkResponseError::Timeout);
        assert_eq!(timeout.outcome, "unknown");
    }
}
