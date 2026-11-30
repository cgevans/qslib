//! Role-based bearer-token authentication.

use std::path::Path;
use std::str::FromStr;

use axum::extract::{Extension, State};
use axum::http::{header, HeaderMap, Request};
use axum::middleware::Next;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::ServerError;
use crate::state::AppState;

/// HTTP authorization roles, ordered from least to most privileged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Observer,
    Controller,
    Administrator,
}

impl FromStr for Role {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "observer" => Ok(Self::Observer),
            "controller" => Ok(Self::Controller),
            "administrator" => Ok(Self::Administrator),
            _ => Err(format!(
                "invalid role `{value}` (expected observer|controller|administrator)"
            )),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct AuthFile {
    #[serde(default)]
    unauthenticated_role: Option<Role>,
    tokens: Vec<TokenConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct TokenConfig {
    name: String,
    sha256: String,
    role: Role,
}

#[derive(Debug, Clone)]
struct TokenRecord {
    name: String,
    sha256: [u8; 32],
    role: Role,
}

/// Effective authentication policy loaded once at startup.
#[derive(Debug, Clone)]
pub struct AuthPolicy {
    tokens: Vec<TokenRecord>,
    unauthenticated_role: Option<Role>,
}

impl AuthPolicy {
    pub fn from_file(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("failed to read auth config {path:?}: {e}"))?;
        let parsed: AuthFile = toml::from_str(&raw)
            .map_err(|e| anyhow::anyhow!("invalid auth config {path:?}: {e}"))?;
        if parsed.tokens.is_empty() {
            anyhow::bail!("auth config must contain at least one [[tokens]] entry");
        }
        let unauthenticated_role = parsed.unauthenticated_role;
        if unauthenticated_role.is_some_and(|role| role > Role::Observer) {
            anyhow::bail!("unauthenticated_role cannot exceed observer");
        }
        let mut tokens = Vec::with_capacity(parsed.tokens.len());
        for entry in parsed.tokens {
            validate_token_name(&entry.name)?;
            let bytes = hex_decode_sha256(&entry.sha256)
                .map_err(|e| anyhow::anyhow!("invalid sha256 for token {:?}: {e}", entry.name))?;
            if tokens.iter().any(|t: &TokenRecord| t.name == entry.name) {
                anyhow::bail!("duplicate token name {:?}", entry.name);
            }
            if tokens
                .iter()
                .any(|token: &TokenRecord| token.sha256 == bytes)
            {
                anyhow::bail!(
                    "duplicate bearer-token digest for token {:?}; each credential must map to exactly one identity and role",
                    entry.name
                );
            }
            tokens.push(TokenRecord {
                name: entry.name,
                sha256: bytes,
                role: entry.role,
            });
        }
        Ok(Self {
            tokens,
            unauthenticated_role,
        })
    }

    /// Allow unauthenticated read-only requests.
    pub fn unauthenticated() -> Self {
        Self {
            tokens: Vec::new(),
            unauthenticated_role: Some(Role::Observer),
        }
    }

    /// Build a policy containing one bearer token and no unauthenticated access.
    pub fn single_bearer_token(
        name: impl Into<String>,
        token: &str,
        role: Role,
    ) -> anyhow::Result<Self> {
        let name = name.into();
        validate_token_name(&name)?;
        if token.is_empty() || token.chars().any(char::is_whitespace) {
            anyhow::bail!("bearer token must be non-empty and contain no whitespace");
        }
        Ok(Self {
            tokens: vec![TokenRecord {
                name,
                sha256: Sha256::digest(token.as_bytes()).into(),
                role,
            }],
            unauthenticated_role: None,
        })
    }

    fn authenticate(&self, token: Option<&str>) -> Option<Principal> {
        if let Some(token) = token {
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            return self.tokens.iter().find_map(|record| {
                constant_time_eq(&digest, &record.sha256).then(|| Principal {
                    name: record.name.clone(),
                    role: record.role,
                })
            });
        }
        self.unauthenticated_role.map(|role| Principal {
            name: "unauthenticated".to_string(),
            role,
        })
    }

    pub fn unauthenticated_role(&self) -> Option<Role> {
        self.unauthenticated_role
    }
}

fn validate_token_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
        anyhow::bail!("token name must contain 1 to 128 non-control characters: {name:?}");
    }
    if name == "unauthenticated" {
        anyhow::bail!(
            "token name \"unauthenticated\" is reserved for requests without credentials"
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct Principal {
    pub name: String,
    pub role: Role,
}

pub async fn require_bearer(
    State(state): State<AppState>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, ServerError> {
    let provided = bearer_token(req.headers())?;
    let principal = state
        .auth
        .authenticate(provided)
        .ok_or_else(|| ServerError::unauthorized("missing or invalid bearer token"))?;
    req.extensions_mut().insert(principal);
    Ok(next.run(req).await)
}

/// Parse one optional Bearer credential; malformed credentials are not absent.
fn bearer_token(headers: &HeaderMap) -> Result<Option<&str>, ServerError> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ServerError::unauthorized(
            "multiple Authorization headers are not allowed",
        ));
    }
    let value = value
        .to_str()
        .map_err(|_| ServerError::unauthorized("invalid Authorization header"))?;
    let mut fields = value.split_ascii_whitespace();
    let scheme = fields.next().unwrap_or_default();
    let token = fields.next().unwrap_or_default();
    if !scheme.eq_ignore_ascii_case("Bearer") || token.is_empty() || fields.next().is_some() {
        return Err(ServerError::unauthorized(
            "Authorization must contain exactly one Bearer token",
        ));
    }
    Ok(Some(token))
}

/// Extract a principal and enforce a minimum role in handlers.
pub fn require_role(
    Extension(principal): Extension<Principal>,
    required: Role,
) -> Result<Principal, ServerError> {
    if principal.role < required {
        return Err(ServerError::forbidden(format!(
            "{} role required (token {:?} has {:?})",
            match required {
                Role::Observer => "observer",
                Role::Controller => "controller",
                Role::Administrator => "administrator",
            },
            principal.name,
            principal.role
        )));
    }
    Ok(principal)
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (left, right) in a.iter().zip(b.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

fn hex_decode_sha256(value: &str) -> Result<[u8; 32], &'static str> {
    let value = value.trim();
    if value.len() != 64 {
        return Err("must contain exactly 64 hexadecimal characters");
    }
    let nibble = |byte| match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("must be hexadecimal"),
    };
    let bytes = value.as_bytes();
    let mut out = [0u8; 32];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = (nibble(bytes[index * 2])? << 4) | nibble(bytes[index * 2 + 1])?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn hashes_are_compared_and_roles_preserved() {
        let hash: [u8; 32] = Sha256::digest(b"secret").into();
        let policy = AuthPolicy {
            tokens: vec![TokenRecord {
                name: "monitor".into(),
                sha256: hash,
                role: Role::Observer,
            }],
            unauthenticated_role: None,
        };
        let principal = policy.authenticate(Some("secret")).unwrap();
        assert_eq!(principal.name, "monitor");
        assert_eq!(principal.role, Role::Observer);
        assert!(policy.authenticate(Some("wrong")).is_none());
    }

    #[test]
    fn token_acl_can_have_an_observer_fallback() {
        let hash: [u8; 32] = Sha256::digest(b"admin-secret").into();
        let policy = AuthPolicy {
            tokens: vec![TokenRecord {
                name: "owner".into(),
                sha256: hash,
                role: Role::Administrator,
            }],
            unauthenticated_role: Some(Role::Observer),
        };

        let administrator = policy.authenticate(Some("admin-secret")).unwrap();
        assert_eq!(administrator.name, "owner");
        assert_eq!(administrator.role, Role::Administrator);

        let unauthenticated = policy.authenticate(None).unwrap();
        assert_eq!(unauthenticated.name, "unauthenticated");
        assert_eq!(unauthenticated.role, Role::Observer);

        // A caller that explicitly supplied a bad credential is rejected; it
        // is not silently treated as an unauthenticated request.
        assert!(policy.authenticate(Some("wrong")).is_none());
    }

    #[test]
    fn programmatic_unauthenticated_policy_is_observer_only() {
        let policy = AuthPolicy::unauthenticated();
        let principal = policy.authenticate(None).unwrap();
        assert_eq!(principal.name, "unauthenticated");
        assert_eq!(principal.role, Role::Observer);
    }

    #[test]
    fn programmatic_bearer_policy_supports_elevated_roles_without_a_fallback() {
        let policy =
            AuthPolicy::single_bearer_token("operator", "secret", Role::Administrator).unwrap();

        assert!(policy.authenticate(None).is_none());
        assert!(policy.authenticate(Some("wrong")).is_none());
        let principal = policy.authenticate(Some("secret")).unwrap();
        assert_eq!(principal.name, "operator");
        assert_eq!(principal.role, Role::Administrator);
    }

    #[test]
    fn programmatic_bearer_policy_validates_identity_and_credential() {
        assert!(
            AuthPolicy::single_bearer_token("unauthenticated", "secret", Role::Observer).is_err()
        );
        assert!(AuthPolicy::single_bearer_token("operator", "", Role::Observer).is_err());
        assert!(AuthPolicy::single_bearer_token("operator", "two words", Role::Observer).is_err());
    }

    #[test]
    fn auth_file_rejects_mutating_unauthenticated_fallback() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.toml");
        let hash = crate::state::sha256_hex(b"admin-secret");
        std::fs::write(
            &path,
            format!(
                "unauthenticated_role = \"controller\"\n\n\
                 [[tokens]]\n\
                 name = \"owner\"\n\
                 sha256 = \"{hash}\"\n\
                 role = \"administrator\"\n"
            ),
        )
        .unwrap();

        let error = AuthPolicy::from_file(&path).unwrap_err().to_string();
        assert!(error.contains("cannot exceed observer"));
    }

    #[test]
    fn bearer_parser_distinguishes_absent_and_malformed_credentials() {
        let mut headers = HeaderMap::new();
        assert_eq!(bearer_token(&headers).unwrap(), None);

        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer secret"),
        );
        assert_eq!(bearer_token(&headers).unwrap(), Some("secret"));

        for malformed in ["Basic secret", "Bearer", "Bearer one two"] {
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(malformed).unwrap(),
            );
            assert_eq!(
                bearer_token(&headers).unwrap_err().status,
                axum::http::StatusCode::UNAUTHORIZED
            );
        }
    }

    #[test]
    fn auth_file_rejects_a_digest_assigned_to_multiple_identities() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.toml");
        let hash = crate::state::sha256_hex(b"shared-secret");
        std::fs::write(
            &path,
            format!(
                "[[tokens]]\nname = \"observer\"\nsha256 = \"{hash}\"\nrole = \"observer\"\n\n\
                 [[tokens]]\nname = \"administrator\"\nsha256 = \"{hash}\"\nrole = \"administrator\"\n"
            ),
        )
        .unwrap();

        let error = AuthPolicy::from_file(&path).unwrap_err().to_string();
        assert!(error.contains("duplicate bearer-token digest"));
    }

    #[test]
    fn auth_file_reserves_the_unauthenticated_identity() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.toml");
        let hash = crate::state::sha256_hex(b"secret");
        std::fs::write(
            &path,
            format!(
                "unauthenticated_role = \"observer\"\n\n\
                 [[tokens]]\nname = \"unauthenticated\"\nsha256 = \"{hash}\"\nrole = \"administrator\"\n"
            ),
        )
        .unwrap();

        let error = AuthPolicy::from_file(&path).unwrap_err().to_string();
        assert!(error.contains("is reserved"));
    }
}
