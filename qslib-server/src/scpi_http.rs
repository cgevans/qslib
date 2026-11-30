//! One-shot SCPI requests, limited by the caller's role and server policy.

use axum::body::Bytes;
use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use qslib_core::commands::AccessLevel;

use crate::auth::{Principal, Role};
use crate::error::ServerError;
use crate::scpi::{run_oneshot, OneShot};
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
pub struct ScpiQuery {
    access: Option<String>,
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ScpiJsonBody {
    command: String,
    access: Option<String>,
    timeout_ms: Option<u64>,
}

fn parse_access(s: &str) -> Result<AccessLevel, ServerError> {
    AccessLevel::try_from(s.to_string()).map_err(|_| {
        ServerError::bad_request(format!(
            "invalid access level `{s}` (expected Guest|Observer|Controller|Administrator|Full)"
        ))
    })
}

fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .is_some_and(|media_type| {
            media_type.eq_ignore_ascii_case("application/json")
                || media_type
                    .to_ascii_lowercase()
                    .strip_prefix("application/")
                    .is_some_and(|subtype| subtype.ends_with("+json"))
        })
}

pub async fn post_scpi(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(query): Query<ScpiQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ServerError> {
    let (command, access_str, timeout_ms) = if is_json(&headers) {
        let parsed: ScpiJsonBody = serde_json::from_slice(&body)
            .map_err(|e| ServerError::bad_request(format!("invalid JSON body: {e}")))?;
        (
            parsed.command,
            parsed.access.or(query.access),
            parsed.timeout_ms.or(query.timeout_ms),
        )
    } else {
        let cmd = std::str::from_utf8(&body)
            .map_err(|_| ServerError::bad_request("request body is not valid UTF-8"))?
            .trim()
            .to_string();
        (cmd, query.access, query.timeout_ms)
    };

    if command.is_empty() {
        return Err(ServerError::bad_request("empty SCPI command"));
    }
    // Embedded newlines could inject an unmonitored second command on the
    // elevated connection. Multi-command sessions belong in the tunnel.
    if command.contains(['\n', '\r']) {
        return Err(ServerError::bad_request(
            "SCPI command must be a single line (no CR/LF); use the SCPI tunnel for multi-command or multiline sessions",
        ));
    }
    if let Some(reason) = continues_past_line(&command) {
        return Err(ServerError::bad_request(format!(
            "SCPI command {reason}, so the instrument would wait for the next line; use the SCPI tunnel for multiline commands"
        )));
    }

    let access = match access_str {
        Some(s) => parse_access(&s)?,
        None => AccessLevel::Observer,
    };
    authorize(&state, principal.role, &access)?;
    let timeout_ms = timeout_ms.unwrap_or(30_000).min(600_000);

    let result = run_oneshot(&state, &command, access, timeout_ms).await?;

    match result {
        OneShot::ScpiError(err) => Err(ServerError::scpi(err)),
        OneShot::Ok(ok) => Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            ok,
        )
            .into_response()),
    }
}

/// The highest access level a role may ask for, before the --max-access cap.
/// The one-shot session is set to the requested level, and the instrument
/// decides which commands that level may run.
fn role_ceiling(state: &AppState, role: Role) -> AccessLevel {
    match role {
        Role::Controller | Role::Administrator
            if state.allow_controls && state.allow_file_writes =>
        {
            AccessLevel::Full
        }
        _ => AccessLevel::Observer,
    }
}

fn authorize(state: &AppState, role: Role, access: &AccessLevel) -> Result<(), ServerError> {
    let ceiling = role_ceiling(state, role);
    if *access > ceiling {
        return Err(ServerError::forbidden(format!(
            "requested access level {} exceeds the {} allowed for this token",
            String::from(access.clone()),
            String::from(ceiling)
        )));
    }
    Ok(())
}

/// Why the instrument would read the line after `command` as part of it, if
/// it would: a backslash at the end of the line continues it, and a `<<<` or
/// `<tag>` quotation continues until it is closed. Quotations are not
/// recognised within quotes, and backslash escapes are not recognised within
/// single quotes.
fn continues_past_line(command: &str) -> Option<&'static str> {
    let bytes = command.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if in_single {
            in_single = byte != b'\'';
            i += 1;
            continue;
        }
        match byte {
            b'\\' => {
                if bytes[i + 1..].iter().all(u8::is_ascii_whitespace) {
                    return Some("ends in a backslash");
                }
                i += 2;
                continue;
            }
            b'"' => in_double = !in_double,
            b'\'' if !in_double => in_single = true,
            b'<' if !in_double => {
                if let Some(end) = quotation_end(bytes, i) {
                    match end {
                        Some(end) => {
                            i = end;
                            continue;
                        }
                        None => return Some("has an unclosed quotation"),
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// For a `<<<` or opening `<tag>` quotation at `start`, the position after its
/// matching close, or `None` when it is not closed on this line. Returns
/// `None` (outer) when there is no opening quotation at `start`.
fn quotation_end(bytes: &[u8], start: usize) -> Option<Option<usize>> {
    if bytes[start..].starts_with(b"<<<") {
        let mut balance = 1;
        let mut i = start + 3;
        while i + 3 <= bytes.len() {
            match &bytes[i..i + 3] {
                b"<<<" => balance += 1,
                b">>>" => balance -= 1,
                _ => {
                    i += 1;
                    continue;
                }
            }
            i += 3;
            if balance == 0 {
                return Some(Some(i));
            }
        }
        return Some(None);
    }
    // As a token, a tag has no space after `<`.
    if bytes.get(start + 1).is_some_and(u8::is_ascii_whitespace) {
        return None;
    }
    let (closing, name, mut i) = xml_tag(bytes, start)?;
    if closing {
        return None;
    }
    let mut balance = 1;
    while i < bytes.len() {
        match xml_tag(bytes, i) {
            Some((closing, tag, end)) => {
                if tag == name {
                    balance += if closing { -1 } else { 1 };
                    if balance == 0 {
                        return Some(Some(end));
                    }
                }
                i = end;
            }
            None => i += 1,
        }
    }
    Some(None)
}

/// A tag at `start` as InstrumentServer matches it
/// (`<(/?)\s*(\w[\w.]*)[^/>]*>`): whether it closes, its name, and the
/// position after it.
fn xml_tag(bytes: &[u8], start: usize) -> Option<(bool, &[u8], usize)> {
    let word = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    let mut i = start + 1;
    if bytes.get(start) != Some(&b'<') {
        return None;
    }
    let closing = bytes.get(i) == Some(&b'/');
    if closing {
        i += 1;
    }
    while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
        i += 1;
    }
    let name_start = i;
    if !bytes.get(i).is_some_and(word) {
        return None;
    }
    while bytes.get(i).is_some_and(|b| word(b) || *b == b'.') {
        i += 1;
    }
    let name = &bytes[name_start..i];
    while bytes.get(i).is_some_and(|b| *b != b'/' && *b != b'>') {
        i += 1;
    }
    (bytes.get(i) == Some(&b'>')).then_some((closing, name, i + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_the_instrument_would_continue_are_recognised() {
        for command in [
            "POW?",
            "SYST:EXEC \"echo a\\\\\"",
            "FILE:WRITE x <quote>a <b> c</quote>",
            "FILE:WRITE x <<<a <<<b>>> c>>>",
            "IF 1 < 2",
            "X \"<quote>\"",
            "X 'a\\'",
            "X <a/>",
        ] {
            assert_eq!(continues_past_line(command), None, "{command}");
        }
        for command in [
            "POW? \\",
            "POW? \\  ",
            "X \"a \\",
            "FILE:WRITE x <quote>a",
            "FILE:WRITE x <quote>a <quote>b</quote>",
            "FILE:WRITE x <<<a",
            "X '' <multiline.protocol>",
        ] {
            assert!(continues_past_line(command).is_some(), "{command}");
        }
    }
}
