//! The three Cloudflare API calls DNS-01 needs: find the domain's zone, and create and
//! delete TXT records by record ID. Errors never contain the API token.

use super::http::Connector;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request,
    header::{AUTHORIZATION, CONTENT_TYPE},
};
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

/// Cloudflare's API base.
pub const API: &str = "https://api.cloudflare.com/client/v4";
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Cloudflare's shortest TTL for a non-proxied record.
const TXT_TTL: u32 = 60;

#[derive(Clone)]
pub struct Cloudflare {
    client: Client<Connector, Full<Bytes>>,
    base: String,
    token: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Zone {
    pub id: String,
    pub name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum CloudflareError {
    #[error("no Cloudflare zone contains {0}; the zone must exist before certificates are issued")]
    NoZone(String),
    #[error("Cloudflare {step} failed: {detail}")]
    Api { step: &'static str, detail: String },
}

#[derive(Deserialize)]
struct Envelope<T> {
    #[serde(default)]
    success: bool,
    #[serde(default)]
    errors: Vec<Message>,
    result: Option<T>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    code: i64,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct Record {
    id: String,
}

impl Cloudflare {
    /// A client for the API at `base` ([`API`] outside tests).
    pub fn new(connector: Connector, base: &str, token: String) -> Self {
        Self {
            client: Client::builder(TokioExecutor::new()).build(connector),
            base: base.trim_end_matches('/').to_owned(),
            token,
        }
    }

    /// The zone holding `domain`: the domain itself or its nearest parent with a zone.
    pub async fn zone_for(&self, domain: &str) -> Result<Zone, CloudflareError> {
        let labels: Vec<&str> = domain.split('.').collect();
        for start in 0..labels.len().saturating_sub(1) {
            let candidate = labels[start..].join(".");
            let zones: Vec<Zone> = self
                .call(
                    Method::GET,
                    &format!("/zones?name={candidate}"),
                    None,
                    "zone lookup",
                )
                .await?;
            if let Some(zone) = zones.into_iter().next() {
                return Ok(zone);
            }
        }
        Err(CloudflareError::NoZone(domain.to_owned()))
    }

    /// Creates a TXT record and returns its ID, for deleting exactly this record later.
    pub async fn create_txt(
        &self,
        zone: &Zone,
        name: &str,
        content: &str,
    ) -> Result<String, CloudflareError> {
        let record: Record = self
            .call(
                Method::POST,
                &format!("/zones/{}/dns_records", zone.id),
                Some(json!({"type": "TXT", "name": name, "content": content, "ttl": TXT_TTL})),
                "TXT record creation",
            )
            .await?;
        Ok(record.id)
    }

    /// IDs of the TXT records named `name`, such as ones an interrupted attempt left.
    pub async fn txt_records(
        &self,
        zone: &Zone,
        name: &str,
    ) -> Result<Vec<String>, CloudflareError> {
        let records: Vec<Record> = self
            .call(
                Method::GET,
                &format!("/zones/{}/dns_records?type=TXT&name={name}", zone.id),
                None,
                "TXT record lookup",
            )
            .await?;
        Ok(records.into_iter().map(|record| record.id).collect())
    }

    pub async fn delete_record(&self, zone: &Zone, record_id: &str) -> Result<(), CloudflareError> {
        let _: Value = self
            .call(
                Method::DELETE,
                &format!("/zones/{}/dns_records/{record_id}", zone.id),
                None,
                "TXT record deletion",
            )
            .await?;
        Ok(())
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        step: &'static str,
    ) -> Result<T, CloudflareError> {
        let failed = |detail: String| CloudflareError::Api { step, detail };
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(AUTHORIZATION, format!("Bearer {}", self.token));
        let body = match body {
            Some(body) => {
                request = request.header(CONTENT_TYPE, "application/json");
                Bytes::from(body.to_string())
            }
            None => Bytes::new(),
        };
        let request = request
            .body(Full::new(body))
            .map_err(|error| failed(error.to_string()))?;
        let exchange = async {
            let response = self
                .client
                .request(request)
                .await
                .map_err(|error| failed(format!("request failed: {error}")))?;
            let status = response.status();
            let bytes = response
                .into_body()
                .collect()
                .await
                .map_err(|error| failed(format!("response failed: {error}")))?
                .to_bytes();
            Ok::<_, CloudflareError>((status, bytes))
        };
        let (status, bytes) = timeout(CALL_TIMEOUT, exchange)
            .await
            .map_err(|_| failed("timed out".to_owned()))??;
        let envelope: Envelope<T> = serde_json::from_slice(&bytes)
            .map_err(|_| failed(format!("HTTP {status} with an unreadable body")))?;
        if !status.is_success() || !envelope.success {
            let messages: Vec<String> = envelope
                .errors
                .iter()
                .map(|error| format!("{} {}", error.code, error.message))
                .collect();
            return Err(failed(format!("HTTP {status}: {}", messages.join("; "))));
        }
        envelope
            .result
            .ok_or_else(|| failed(format!("HTTP {status} without a result")))
    }
}
