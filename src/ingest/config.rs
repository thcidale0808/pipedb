//! What `pipedb serve --ingest FILE` reads.

use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;

use serde_json::Value as Json;

use crate::core::jsonl::Record;
use crate::core::python::PyRepr;
use crate::error::{Error, IoContext, Result};
use crate::types::Identifier;

pub const DEFAULT_PORT: u16 = 8480;

/// Long enough that a token cannot be guessed, if it is random.
const SHORTEST_TOKEN: usize = 16;

const KEYS: [&str; 5] = ["listen", "allow_remote", "token_file", "targets", "paused"];

/// The secret that a client sends. It is never shown.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Token(String);

impl Token {
    fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).at(path)?;
        let token = text.trim();
        if token.len() < SHORTEST_TOKEN || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Error::schema(format!(
                "{}: the token must be one word of at least {SHORTEST_TOKEN} ASCII characters",
                path.display()
            )));
        }
        Ok(Self(token.to_owned()))
    }

    /// Compare in a time that does not tell how much of `given` is right.
    pub fn matches(&self, given: &[u8]) -> bool {
        let own = self.0.as_bytes();
        let differing = own.iter().zip(given).fold(0, |differing, (a, b)| {
            std::hint::black_box(differing | (a ^ b))
        });
        own.len() == given.len() && differing == 0
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token")
    }
}

/// Where to listen, for whom, and which Tables they can write to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestConfig {
    pub(super) listen: SocketAddr,
    pub(super) token: Token,
    /// The name each target has in a URL, and its Table.
    pub(super) targets: Vec<(String, String)>,
    /// Accept records, but do not deliver them.
    pub paused: bool,
}

impl IngestConfig {
    /// Read a JSON file. A relative `token_file` is next to it.
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read(path).at(path)?;
        let invalid = |message: String| Error::schema(format!("{}: {message}", path.display()));
        let config: Record = serde_json::from_slice(&text)
            .map_err(|error| invalid(format!("not a JSON object: {error}")))?;
        if let Some(key) = config.keys().find(|key| !KEYS.contains(&key.as_str())) {
            return Err(invalid(format!("unknown key {}", PyRepr(key))));
        }
        let flag = |key: &str| match config.get(key) {
            None => Ok(false),
            Some(Json::Bool(flag)) => Ok(*flag),
            Some(_) => Err(invalid(format!("{key} must be true or false"))),
        };

        let listen = match config.get("listen") {
            None => SocketAddr::from((Ipv4Addr::LOCALHOST, DEFAULT_PORT)),
            Some(listen) => listen
                .as_str()
                .and_then(|listen| listen.parse().ok())
                .ok_or_else(|| {
                    invalid("listen must be an IP address and a port, as 127.0.0.1:8480".into())
                })?,
        };
        if !listen.ip().is_loopback() && !flag("allow_remote")? {
            let message = format!(
                "listen {listen} can be reached from other machines, which needs \
                 \"allow_remote\": true"
            );
            return Err(invalid(message));
        }

        let Some(Json::String(token_file)) = config.get("token_file") else {
            return Err(invalid("token_file must name a file".into()));
        };
        let token = Token::load(&path.parent().unwrap_or(Path::new("")).join(token_file))?;

        let targets = match config.get("targets") {
            Some(Json::Object(targets)) if !targets.is_empty() => targets,
            _ => {
                return Err(invalid(
                    "targets must map at least one name to a Table".into(),
                ));
            }
        };
        let targets = targets
            .iter()
            .map(|(name, table)| {
                Identifier(name)
                    .validate()
                    .map_err(|_| invalid(format!("invalid target name {}", PyRepr(name))))?;
                let table = table
                    .as_str()
                    .ok_or_else(|| invalid(format!("target {} must name a Table", PyRepr(name))))?;
                Ok((name.clone(), table.to_owned()))
            })
            .collect::<Result<_>>()?;

        Ok(Self {
            listen,
            token,
            targets,
            paused: flag("paused")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "0123456789abcdef";

    fn load(config: &str) -> std::result::Result<IngestConfig, String> {
        load_with(config, TOKEN)
    }

    fn load_with(config: &str, token: &str) -> std::result::Result<IngestConfig, String> {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("token"), token).unwrap();
        let path = dir.path().join("ingest.json");
        fs::write(&path, config).unwrap();
        let root = format!("{}/", dir.path().display());
        IngestConfig::load(&path).map_err(|error| error.message.replace(&root, ""))
    }

    #[test]
    fn the_defaults_are_a_loopback_address_and_delivery() {
        let config = load(r#"{"token_file": "token", "targets": {"a": "t", "b": "u"}}"#).unwrap();
        assert_eq!(config.listen.to_string(), "127.0.0.1:8480");
        assert!(!config.paused);
        let targets = [("a", "t"), ("b", "u")].map(|(a, b)| (a.to_owned(), b.to_owned()));
        assert_eq!(config.targets, targets);
        assert!(!format!("{config:?}").contains(TOKEN));
    }

    #[test]
    fn a_remote_address_needs_consent() {
        let config = |listen: &str, more: &str| {
            load(&format!(
                r#"{{"listen": "{listen}", "token_file": "token", "targets": {{"a": "t"}}{more}}}"#
            ))
        };
        for listen in ["127.0.0.1:0", "127.1.2.3:80", "[::1]:80"] {
            config(listen, "").unwrap();
        }
        for listen in ["0.0.0.0:80", "[::]:80", "192.0.2.1:80"] {
            for more in ["", r#", "allow_remote": false"#] {
                let error = config(listen, more).unwrap_err();
                assert!(error.contains("needs \"allow_remote\": true"), "{error}");
            }
            let remote = config(listen, r#", "allow_remote": true"#).unwrap();
            assert_eq!(remote.listen.to_string(), listen);
        }
    }

    #[test]
    fn bad_files_are_refused() {
        for (config, message) in [
            ("[]", "not a JSON object"),
            (r#"{"port": 1}"#, "unknown key 'port'"),
            (r#"{"listen": "localhost"}"#, "listen must be an IP address"),
            (
                r#"{"listen": "0.0.0.0:1", "allow_remote": 1}"#,
                "true or false",
            ),
            (r#"{"targets": {"a": "t"}}"#, "token_file must name a file"),
            (r#"{"token_file": "none"}"#, "No such file"),
            (r#"{"token_file": "token"}"#, "targets must map"),
            (
                r#"{"token_file": "token", "targets": {}}"#,
                "targets must map",
            ),
            (
                r#"{"token_file": "token", "targets": {"a/b": "t"}}"#,
                "invalid target name 'a/b'",
            ),
            (
                r#"{"token_file": "token", "targets": {"a": 1}}"#,
                "target 'a' must name a Table",
            ),
            (
                r#"{"token_file": "token", "targets": {"a": "t"}, "paused": "no"}"#,
                "paused must be true or false",
            ),
        ] {
            let error = load(config).unwrap_err();
            assert!(error.contains(message), "{config}: {error}");
        }
    }

    #[test]
    fn a_token_is_one_long_word() {
        let config = r#"{"token_file": "token", "targets": {"a": "t"}}"#;
        let token = load_with(config, &format!("{TOKEN}\n")).unwrap().token;
        assert!(token.matches(TOKEN.as_bytes()));
        for other in [
            "",
            "0123456789abcde",
            "0123456789abcdeF",
            "0123456789abcdef0",
        ] {
            assert!(!token.matches(other.as_bytes()), "{other}");
        }
        for bad in ["", "short", "0123456789 abcdef", "0123456789abcdé"] {
            let error = load_with(config, bad).unwrap_err();
            assert!(error.contains("at least 16 ASCII characters"), "{error}");
            assert!(bad.is_empty() || !error.contains(bad), "{error}");
        }
    }
}
