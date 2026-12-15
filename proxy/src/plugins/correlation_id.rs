//! `correlation-id`: reads or generates a request ID header and can echo it to the client.
//!
//! Kong reference: 3.9.5 `kong/plugins/correlation-id/handler.lua` (priority 100001). The
//! access handler sets the header for the upstream when it is missing or blank; the
//! response handler echoes the same value, generating one when access did not run.
//! Intentional differences are listed in `vanguard_plugins::correlation_id`.

use crate::pipeline::exchange::{MatchedRoute, PluginState, RequestHead, ResponseHead};
use hyper::header::{HeaderName, HeaderValue};
use sec::{Flow, Mut, Read, Res};
use std::{cell::Cell, io};
use uuid::Uuid;
use vanguard_plugins::correlation_id::{Config, Generator};

pub struct Compiled {
    header_name: HeaderName,
    generator: Generator,
    echo_downstream: bool,
}

impl Compiled {
    pub fn new(config: Config) -> io::Result<Self> {
        let header_name = HeaderName::from_bytes(config.header_name.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid header_name"))?;
        Ok(Self {
            header_name,
            generator: config.generator,
            echo_downstream: config.echo_downstream,
        })
    }

    #[cfg(test)]
    pub fn header_name(&self) -> &HeaderName {
        &self.header_name
    }
}

/// Per-worker ID state: Kong's `uuid#counter` uses one UUID per worker and a counter.
pub struct RequestIds {
    worker: String,
    counter: Cell<u64>,
}

impl RequestIds {
    pub fn new() -> Self {
        Self {
            worker: Uuid::new_v4().to_string(),
            counter: Cell::new(0),
        }
    }

    fn generate(&self, generator: Generator) -> HeaderValue {
        let id = match generator {
            Generator::Uuid => Uuid::new_v4().to_string(),
            Generator::UuidCounter => {
                let next = self.counter.get() + 1;
                self.counter.set(next);
                format!("{}#{next}", self.worker)
            }
        };
        HeaderValue::try_from(id).expect("generated IDs are visible ASCII")
    }
}

/// Kong treats a missing, empty, or whitespace-only header as absent.
fn present<'a>(head: &'a RequestHead, name: &HeaderName) -> Option<&'a HeaderValue> {
    head.headers()
        .get(name)
        .filter(|value| !value.as_bytes().trim_ascii().is_empty())
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    mut head: Mut<'_, RequestHead>,
    mut state: Mut<'_, PluginState>,
    ids: Res<'_, RequestIds>,
) -> sec::Result<Flow> {
    let Some(config) = matched.plugins().correlation_id() else {
        return Ok(Flow::Continue);
    };
    let id = match present(&head, &config.header_name) {
        Some(id) => id.clone(),
        None => {
            let id = ids.generate(config.generator);
            head.headers_mut()
                .insert(config.header_name.clone(), id.clone());
            id
        }
    };
    // The request head moves upstream; `response` echoes from here.
    state.correlation_id = Some(id);
    Ok(Flow::Continue)
}

pub async fn response(
    matched: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    state: Read<'_, PluginState>,
    mut response: Mut<'_, ResponseHead>,
    ids: Res<'_, RequestIds>,
) -> sec::Result<()> {
    let Some(config) = matched
        .plugins()
        .correlation_id()
        .filter(|config| config.echo_downstream)
    else {
        return Ok(());
    };
    let id = match (&state.correlation_id, present(&head, &config.header_name)) {
        (Some(id), _) | (None, Some(id)) => id.clone(),
        (None, None) => ids.generate(config.generator),
    };
    response.headers.insert(config.header_name.clone(), id);
    Ok(())
}
