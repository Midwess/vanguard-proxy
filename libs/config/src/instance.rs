use std::{env, io, net::IpAddr};

/// How this proxy instance describes itself in the instance registry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstanceConfig {
    /// `VANGUARD_REGION`, else Railway's `RAILWAY_REPLICA_REGION`. Without a region the
    /// instance does not register.
    pub region: Option<String>,
    /// Railway's `RAILWAY_REPLICA_ID`, for operators matching rows to replicas.
    pub railway_replica_id: Option<String>,
    /// `VANGUARD_ADVERTISE_ADDR`: the IP other services reach this instance at. Detected
    /// when unset.
    pub advertise_addr: Option<IpAddr>,
}

impl InstanceConfig {
    pub fn from_env() -> io::Result<Self> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    /// Reads the settings through `lookup`; empty values count as unset.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> io::Result<Self> {
        let value = |name: &str| lookup(name).filter(|value| !value.trim().is_empty());
        let advertise_addr = value("VANGUARD_ADVERTISE_ADDR")
            .map(|value| {
                value.trim().parse::<IpAddr>().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "VANGUARD_ADVERTISE_ADDR must be an IP address",
                    )
                })
            })
            .transpose()?;
        Ok(Self {
            region: value("VANGUARD_REGION").or_else(|| value("RAILWAY_REPLICA_REGION")),
            railway_replica_id: value("RAILWAY_REPLICA_ID"),
            advertise_addr,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn read(pairs: &[(&str, &str)]) -> io::Result<InstanceConfig> {
        let vars: HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        InstanceConfig::from_lookup(|name| vars.get(name).cloned())
    }

    #[test]
    fn railway_variables_describe_the_instance() {
        let config = read(&[
            ("RAILWAY_REPLICA_REGION", "us-west2"),
            ("RAILWAY_REPLICA_ID", "replica-7"),
        ])
        .unwrap();
        assert_eq!(config.region.as_deref(), Some("us-west2"));
        assert_eq!(config.railway_replica_id.as_deref(), Some("replica-7"));
        assert_eq!(config.advertise_addr, None);
    }

    #[test]
    fn vanguard_settings_override_and_empty_values_are_unset() {
        let config = read(&[
            ("VANGUARD_REGION", "eu-west4"),
            ("RAILWAY_REPLICA_REGION", "us-west2"),
            ("VANGUARD_ADVERTISE_ADDR", "fd12::5"),
            ("RAILWAY_REPLICA_ID", ""),
        ])
        .unwrap();
        assert_eq!(config.region.as_deref(), Some("eu-west4"));
        assert_eq!(config.advertise_addr, Some("fd12::5".parse().unwrap()));
        assert_eq!(config.railway_replica_id, None);
        assert_eq!(read(&[("VANGUARD_REGION", " ")]).unwrap().region, None);
    }

    #[test]
    fn an_invalid_advertise_address_is_rejected() {
        let error = read(&[("VANGUARD_ADVERTISE_ADDR", "proxy.internal")]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}
