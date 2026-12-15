use super::CertificateStore;
use rcgen::{CertificateParams, KeyPair};
use std::{fs, net::SocketAddr, path::Path};
use tempfile::TempDir;
use vanguard_config::{CertificateFiles, TlsListenerConfig};

/// A self-signed certificate for `names`, written as `<file>.crt` and `<file>.key`.
/// Returns the files and the certificate's DER bytes.
fn issue(dir: &Path, file: &str, names: &[&str]) -> (CertificateFiles, Vec<u8>) {
    let key = KeyPair::generate().unwrap();
    let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    let certificate = CertificateParams::new(names)
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let files = CertificateFiles {
        chain: dir.join(format!("{file}.crt")),
        key: dir.join(format!("{file}.key")),
    };
    fs::write(&files.chain, certificate.pem()).unwrap();
    fs::write(&files.key, key.serialize_pem()).unwrap();
    (files, certificate.der().to_vec())
}

fn listener(default: CertificateFiles, certificates: Vec<CertificateFiles>) -> TlsListenerConfig {
    TlsListenerConfig {
        addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        default_certificate: default,
        certificates,
    }
}

fn served(store: &CertificateStore, name: Option<&str>) -> Vec<u8> {
    store.select(name).cert[0].as_ref().to_vec()
}

#[test]
fn selects_an_exact_name_then_a_single_label_wildcard_then_the_default() {
    let dir = TempDir::new().unwrap();
    let (default, default_der) = issue(dir.path(), "default", &["default.example.net"]);
    let (wildcard, wildcard_der) = issue(dir.path(), "wildcard", &["*.example.com"]);
    let (exact, exact_der) = issue(dir.path(), "exact", &["api.example.com"]);
    let store = CertificateStore::load(&listener(default, vec![wildcard, exact])).unwrap();

    assert_eq!(served(&store, Some("api.example.com")), exact_der);
    assert_eq!(served(&store, Some("API.Example.COM")), exact_der);
    assert_eq!(served(&store, Some("orders.example.com")), wildcard_der);
    // A wildcard covers one label only.
    assert_eq!(served(&store, Some("a.b.example.com")), default_der);
    assert_eq!(served(&store, Some("example.com")), default_der);
    assert_eq!(served(&store, Some("unknown.test")), default_der);
    assert_eq!(served(&store, None), default_der);
}

#[test]
fn an_exact_name_on_the_default_certificate_beats_a_wildcard() {
    let dir = TempDir::new().unwrap();
    let (default, default_der) = issue(dir.path(), "default", &["pay.example.com"]);
    let (wildcard, wildcard_der) = issue(dir.path(), "wildcard", &["*.example.com"]);
    let store = CertificateStore::load(&listener(default, vec![wildcard])).unwrap();
    assert_eq!(served(&store, Some("pay.example.com")), default_der);
    assert_eq!(served(&store, Some("shop.example.com")), wildcard_der);
}

#[test]
fn rejects_a_name_claimed_by_two_certificates() {
    let dir = TempDir::new().unwrap();
    let (default, _) = issue(dir.path(), "default", &["default.test"]);
    let (first, _) = issue(dir.path(), "first", &["api.example.com"]);
    let (second, _) = issue(dir.path(), "second", &["api.example.com"]);
    let error = CertificateStore::load(&listener(default, vec![first, second]))
        .expect_err("duplicate names are rejected");
    assert!(error.to_string().contains("api.example.com"), "{error}");
}

#[test]
fn rejects_missing_or_invalid_material_without_revealing_keys() {
    let dir = TempDir::new().unwrap();
    let (good, _) = issue(dir.path(), "good", &["good.test"]);
    let (other, _) = issue(dir.path(), "other", &["other.test"]);
    let key_pem = fs::read_to_string(&good.key).unwrap();
    let garbage = dir.path().join("garbage.pem");
    fs::write(&garbage, "not a certificate").unwrap();

    let cases = [
        // Missing files.
        CertificateFiles {
            chain: dir.path().join("missing.crt"),
            key: good.key.clone(),
        },
        CertificateFiles {
            chain: good.chain.clone(),
            key: dir.path().join("missing.key"),
        },
        // No certificate or no key in the files.
        CertificateFiles {
            chain: garbage.clone(),
            key: good.key.clone(),
        },
        CertificateFiles {
            chain: good.chain.clone(),
            key: garbage.clone(),
        },
        // A key that does not belong to the certificate.
        CertificateFiles {
            chain: good.chain.clone(),
            key: other.key.clone(),
        },
        // A key where the chain belongs.
        CertificateFiles {
            chain: good.key.clone(),
            key: good.key.clone(),
        },
    ];
    for files in cases {
        let error = CertificateStore::load(&listener(files.clone(), Vec::new()))
            .err()
            .unwrap_or_else(|| panic!("{files:?} was accepted"));
        let message = error.to_string();
        assert!(
            message.contains(&*files.chain.to_string_lossy())
                || message.contains(&*files.key.to_string_lossy()),
            "the error names the file: {message}"
        );
        assert!(!message.contains("PRIVATE KEY"), "{message}");
        assert!(
            !message.contains(key_pem.lines().nth(1).unwrap()),
            "{message}"
        );
    }
}

#[test]
fn key_exchange_offers_x25519_and_p256_only() {
    let names: Vec<_> = super::provider()
        .kx_groups
        .iter()
        .map(|group| group.name())
        .collect();
    assert_eq!(
        names,
        [rustls::NamedGroup::X25519, rustls::NamedGroup::secp256r1]
    );
}
