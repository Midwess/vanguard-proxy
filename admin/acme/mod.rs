//! Managed TLS certificates: the admin issues and renews certificates for the domains in
//! `VANGUARD_TLS_DOMAINS` from an ACME CA (Let's Encrypt), proving control of each domain
//! with DNS-01 TXT records in its Cloudflare zone, as midwess/gate-man does. Everything
//! is stored in PostgreSQL; every proxy serves the stored certificates.

mod cloudflare;
mod http;
mod issuer;
mod maintenance;

pub use cloudflare::{API as CLOUDFLARE_API, Cloudflare, CloudflareError, Zone};
pub use http::{Connector, connector};
pub use issuer::{IssueError, Issuer};
pub use maintenance::{Maintenance, MaintenanceOptions, PassReport};
