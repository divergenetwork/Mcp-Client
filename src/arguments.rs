//! The arguments a tool of this image is made with: the `arguments` of
//! its template.

use std::collections::{BTreeMap, HashMap};

use http::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

// Every member is stated here and nowhere else: `--schema` prints this
// type's JSON Schema, which is the `schema` of the image's
// `.diverge/DIVERGE.md`, and `/register` reads the arguments as this
// type. An unknown member is refused, so a misspelled setting is never
// silently ignored.

/// The MCP server this tool is: where it is, and the headers and `_meta`
/// sent to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Arguments {
    /// The MCP server's URL, over HTTP or HTTPS, as it serves Streamable
    /// HTTP: `https://example.com/mcp`.
    pub url: String,
    /// HTTP headers sent with every request to the server, each name to
    /// its value: `{"Authorization": "Bearer <token>"}`. A credential the
    /// server needs goes here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// `_meta` members set on every request and notification sent to the
    /// server, each in place of one of the same name already there:
    /// `{"com.example/tenant": "acme"}`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub meta: Map<String, Value>,
}

/// The arguments, checked: the URL and the headers as they are sent.
#[derive(Debug, Clone)]
pub struct Checked {
    pub url: String,
    pub headers: HashMap<HeaderName, HeaderValue>,
    pub meta: Map<String, Value>,
}

impl Arguments {
    /// The arguments as they are sent, or why they cannot be.
    pub fn checked(&self) -> Result<Checked, String> {
        let url = reqwest::Url::parse(&self.url).map_err(|error| format!("`url` is not a URL: {error}"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(format!("`url` is reached over HTTP or HTTPS, and {:?} is over {}", self.url, url.scheme()));
        }
        let mut headers = HashMap::new();
        for (name, value) in &self.headers {
            let header = HeaderName::from_bytes(name.as_bytes()).map_err(|_| format!("`headers` has {name:?}, which is no header's name"))?;
            let value = HeaderValue::from_str(value).map_err(|_| format!("`headers` gives {name:?} a value no header may have"))?;
            headers.insert(header, value);
        }
        Ok(Checked { url: self.url.clone(), headers, meta: self.meta.clone() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Arguments, serde_json::Error> {
        serde_json::from_str(text)
    }

    #[test]
    fn the_arguments_are_read() {
        let bare = read(r#"{"url":"https://example.com/mcp"}"#).expect("a URL alone");
        assert!(bare.headers.is_empty());
        let both = read(r#"{"url":"https://example.com/mcp","headers":{"Authorization":"Bearer x"}}"#).expect("headers");
        assert_eq!(both.headers.get("Authorization").map(String::as_str), Some("Bearer x"));
        assert!(read(r#"{}"#).is_err());
        assert!(read(r#"{"url":"https://example.com/mcp","name":"x"}"#).is_err());
        assert!(read(r#"{"url":"https://example.com/mcp","headers":{"A":1}}"#).is_err());
        let meta = read(r#"{"url":"https://example.com/mcp","meta":{"com.example/tenant":"acme","n":1}}"#).expect("meta");
        assert_eq!(meta.meta.get("n"), Some(&serde_json::json!(1)));
        assert!(read(r#"{"url":"https://example.com/mcp","meta":[1]}"#).is_err());
    }

    #[test]
    fn the_arguments_are_checked_as_they_are_sent() {
        let checked = read(r#"{"url":"http://127.0.0.1:9/mcp","headers":{"X-Key":"k"}}"#).expect("read").checked().expect("sendable");
        assert_eq!(checked.headers.get(&HeaderName::from_static("x-key")).map(|value| value.as_bytes()), Some(&b"k"[..]));
        for wrong in [r#"{"url":"not a url"}"#, r#"{"url":"ftp://example.com/mcp"}"#, r#"{"url":"https://example.com","headers":{"bad name":"x"}}"#, r#"{"url":"https://example.com","headers":{"X":"a\nb"}}"#] {
            assert!(read(wrong).expect("read").checked().is_err(), "{wrong}");
        }
    }
}
