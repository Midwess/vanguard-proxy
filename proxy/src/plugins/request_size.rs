//! `request-size-limiting` (Kong 3.9.5 reference; see `vanguard_plugins::request_size_limiting`).

use vanguard_plugins::request_size_limiting::Config;

pub struct Compiled {
    allowed_bytes: u64,
    require_content_length: bool,
}

impl Compiled {
    pub fn new(config: &Config) -> Self {
        Self {
            allowed_bytes: config.allowed_bytes(),
            require_content_length: config.require_content_length,
        }
    }

    pub fn allowed_bytes(&self) -> u64 {
        self.allowed_bytes
    }

    pub fn require_content_length(&self) -> bool {
        self.require_content_length
    }
}
