//! `response-transformer` (Kong 3.9.5 reference; see `vanguard_plugins::response_transformer`).
//! Edits only the response headers it names, on upstream and local responses alike, as
//! Kong's `header_filter` does. Bodies pass through untouched.

use crate::pipeline::exchange::{MatchedRoute, ResponseHead};
use hyper::{
    HeaderMap,
    header::{HeaderName, HeaderValue},
};
use sec::{Mut, Read};
use std::io;
use vanguard_plugins::{
    request_transformer::pair,
    response_transformer::{Config, removed_name},
};

pub struct Compiled {
    remove: Vec<HeaderName>,
    rename: Vec<(HeaderName, HeaderName)>,
    replace: Vec<(HeaderName, HeaderValue)>,
    add: Vec<(HeaderName, HeaderValue)>,
    append: Vec<(HeaderName, HeaderValue)>,
}

impl Compiled {
    pub fn new(config: &Config) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid response-transformer configuration",
            )
        };
        let name = |name: &str| HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid());
        let pairs = |entries: &[String]| -> io::Result<Vec<(HeaderName, HeaderValue)>> {
            entries
                .iter()
                .map(|entry| {
                    let (header, value) = pair(entry).ok_or_else(invalid)?;
                    Ok((
                        name(header)?,
                        HeaderValue::from_str(value).map_err(|_| invalid())?,
                    ))
                })
                .collect()
        };
        Ok(Self {
            remove: config
                .remove
                .headers
                .iter()
                .map(|entry| name(removed_name(entry)))
                .collect::<io::Result<_>>()?,
            rename: config
                .rename
                .headers
                .iter()
                .map(|entry| {
                    let (old, new) = pair(entry).ok_or_else(invalid)?;
                    Ok((name(old)?, name(new)?))
                })
                .collect::<io::Result<_>>()?,
            replace: pairs(&config.replace.headers)?,
            add: pairs(&config.add.headers)?,
            append: pairs(&config.append.headers)?,
        })
    }

    /// Applies the edits in Kong's order. `rename`, `replace`, and `add` test the headers
    /// as the response arrived: a header removed first is still "present" to them.
    fn apply(&self, headers: &mut HeaderMap) {
        let renamed: Vec<Vec<HeaderValue>> = self
            .rename
            .iter()
            .map(|(old, _)| headers.get_all(old).iter().cloned().collect())
            .collect();
        let replaced: Vec<bool> = self
            .replace
            .iter()
            .map(|(name, _)| headers.contains_key(name))
            .collect();
        let added: Vec<bool> = self
            .add
            .iter()
            .map(|(name, _)| headers.contains_key(name))
            .collect();

        for name in &self.remove {
            headers.remove(name);
        }
        for ((old, new), values) in self.rename.iter().zip(renamed) {
            if values.is_empty() || old == new {
                continue;
            }
            headers.remove(new);
            for value in values {
                headers.append(new, value);
            }
            headers.remove(old);
        }
        for ((name, value), present) in self.replace.iter().zip(replaced) {
            if present {
                headers.insert(name, value.clone());
            }
        }
        for ((name, value), present) in self.add.iter().zip(added) {
            if !present {
                headers.insert(name, value.clone());
            }
        }
        for (name, value) in &self.append {
            headers.append(name, value.clone());
        }
    }
}

pub async fn response(
    matched: Read<'_, MatchedRoute>,
    mut response: Mut<'_, ResponseHead>,
) -> sec::Result<()> {
    if let Some(config) = matched.plugins().response_transformer() {
        config.apply(&mut response.headers);
    }
    Ok(())
}
