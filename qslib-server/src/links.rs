//! HAL `_links`, and `_templates` keys naming permitted mutations.
//!
//! Representations stay `application/json`; links and templates are strictly
//! additive envelope fields. Links are advisory: server-side verification
//! remains authoritative, so a request may still fail with 403 or 409 even
//! when the corresponding key was present.

use axum::response::{IntoResponse, Response};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use crate::auth::Role;
use crate::state::AppState;

#[derive(Debug, Clone)]
pub struct Link {
    pub href: String,
    pub templated: bool,
}

impl Serialize for Link {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let fields = 1 + usize::from(self.templated);
        let mut map = serializer.serialize_map(Some(fields))?;
        map.serialize_entry("href", &self.href)?;
        if self.templated {
            map.serialize_entry("templated", &true)?;
        }
        map.end()
    }
}

/// Insertion-ordered `_links` object.
#[derive(Debug, Clone, Default)]
pub struct Links {
    entries: Vec<(&'static str, Link)>,
}

impl Links {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn push(&mut self, rel: &'static str, link: Link) {
        self.entries.push((rel, link));
    }
}

impl Serialize for Links {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.entries.len()))?;
        for (rel, link) in &self.entries {
            map.serialize_entry(rel, link)?;
        }
        map.end()
    }
}

/// Insertion-ordered `_templates` object; each key maps to an empty object.
#[derive(Debug, Clone, Default)]
pub struct Templates {
    keys: Vec<&'static str>,
}

impl Templates {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

impl Serialize for Templates {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.keys.len()))?;
        for key in &self.keys {
            map.serialize_entry(key, &serde_json::Map::new())?;
        }
        map.end()
    }
}

/// A JSON representation with additive `_links` and `_templates` fields.
///
/// The body must serialize to a JSON object. Ad-hoc handlers use `Hal<Value>`
/// to limit monomorphization.
#[derive(Debug, Clone, Serialize)]
pub struct Hal<T: Serialize> {
    #[serde(flatten)]
    body: T,
    #[serde(rename = "_links", skip_serializing_if = "Links::is_empty")]
    links: Links,
    #[serde(rename = "_templates", skip_serializing_if = "Templates::is_empty")]
    templates: Templates,
}

impl<T: Serialize> Hal<T> {
    pub fn new(body: T) -> Self {
        Self {
            body,
            links: Links::default(),
            templates: Templates::default(),
        }
    }

    pub fn link(mut self, rel: &'static str, href: impl Into<String>) -> Self {
        self.links.push(
            rel,
            Link {
                href: href.into(),
                templated: false,
            },
        );
        self
    }

    pub fn link_when(self, condition: bool, rel: &'static str, href: impl Into<String>) -> Self {
        if condition {
            self.link(rel, href)
        } else {
            self
        }
    }

    pub fn templated_link(mut self, rel: &'static str, href: impl Into<String>) -> Self {
        self.links.push(
            rel,
            Link {
                href: href.into(),
                templated: true,
            },
        );
        self
    }

    pub fn template_when(mut self, condition: bool, key: &'static str) -> Self {
        if condition {
            self.templates.keys.push(key);
        }
        self
    }
}

impl<T: Serialize> IntoResponse for Hal<T> {
    fn into_response(self) -> Response {
        axum::Json(self).into_response()
    }
}

fn byte_is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

/// Percent-encode one path segment, leaving only RFC 3986 unreserved bytes.
pub fn encode_segment(segment: &str) -> String {
    let mut output = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte_is_unreserved(byte) {
            output.push(byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

/// Percent-encode a `/`-separated relative path, segment by segment.
pub fn encode_rel_path(path: &str) -> String {
    path.split('/')
        .map(encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

/// Policy- and role-conditional affordances for one authenticated request.
pub struct Affordances<'a> {
    state: &'a AppState,
    role: Role,
}

impl<'a> Affordances<'a> {
    pub fn new(state: &'a AppState, role: Role) -> Self {
        Self { state, role }
    }

    pub fn can_control(&self) -> bool {
        self.role >= Role::Controller && self.state.allow_controls
    }

    pub fn can_write_files(&self) -> bool {
        self.role >= Role::Controller && self.state.allow_file_writes
    }

    pub fn can_raw_scpi(&self) -> bool {
        self.state.enable_raw_scpi
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[derive(Serialize)]
    struct Body {
        name: &'static str,
        count: u32,
    }

    #[test]
    fn links_and_templates_flatten_over_a_struct_body() {
        let hal = Hal::new(Body {
            name: "run",
            count: 2,
        })
        .link("self", "/api/v1/runs/run")
        .templated_link("qs:run", "/api/v1/runs/{name}")
        .template_when(true, "start-run")
        .template_when(false, "put-file");
        let value = serde_json::to_value(&hal).unwrap();
        assert_eq!(value["name"], "run");
        assert_eq!(value["count"], 2);
        assert_eq!(value["_links"]["self"]["href"], "/api/v1/runs/run");
        assert_eq!(value["_links"]["self"].get("templated"), None);
        assert_eq!(value["_links"]["qs:run"]["templated"], true);
        assert_eq!(value["_templates"], json!({"start-run": {}}));
    }

    #[test]
    fn links_flatten_over_a_value_body_without_spurious_fields() {
        let hal = Hal::new(json!({"experiments": ["a"]})).link("self", "/api/v1/experiments");
        let value = serde_json::to_value(&hal).unwrap();
        assert_eq!(value["experiments"][0], "a");
        assert_eq!(value["_links"]["self"]["href"], "/api/v1/experiments");
        assert_eq!(value.get("_templates"), None);
    }

    #[test]
    fn empty_envelope_fields_are_omitted() {
        let value = serde_json::to_value(Hal::new(json!({"a": 1}))).unwrap();
        assert_eq!(value, json!({"a": 1}));
    }

    #[test]
    fn path_encoding_is_segment_wise_and_conservative() {
        assert_eq!(encode_segment("demo run (2)"), "demo%20run%20%282%29");
        assert_eq!(encode_segment("safe-name_1.0~x"), "safe-name_1.0~x");
        assert_eq!(
            encode_rel_path("apldbio/sds/quant data.xml"),
            "apldbio/sds/quant%20data.xml"
        );
        assert_eq!(encode_rel_path(""), "");
    }
}
