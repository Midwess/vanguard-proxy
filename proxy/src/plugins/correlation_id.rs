//! `correlation-id` (Kong 3.9.5 reference; see `vanguard_plugins::correlation_id`).

use hyper::header::HeaderName;
use std::io;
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

    pub fn header_name(&self) -> &HeaderName {
        &self.header_name
    }

    pub fn generator(&self) -> Generator {
        self.generator
    }

    pub fn echo_downstream(&self) -> bool {
        self.echo_downstream
    }
}
