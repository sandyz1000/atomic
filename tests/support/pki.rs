//! Throwaway certificate authority and node certificates for the mutual-TLS tests.
//!
//! Shared by path (`#[path = ".../tests/support/pki.rs"] mod pki;`) so every crate that
//! tests TLS generates its material the same way. The including crate needs `rcgen`,
//! `tempfile` and `atomic-data` as dependencies.
#![allow(dead_code)]

use std::net::IpAddr;
use std::path::Path;

use atomic_data::tls::TlsFiles;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, SanType, date_time_ymd,
};

/// A certificate authority that can sign node certificates.
pub struct Ca {
    issuer: Issuer<'static, KeyPair>,
    pub cert_pem: String,
}

/// One node's certificate chain and private key, PEM encoded.
pub struct Identity {
    pub cert_pem: String,
    pub key_pem: String,
}

/// Validity of an issued certificate.
#[derive(Clone, Copy)]
pub enum Validity {
    Current,
    Expired,
}

impl Ca {
    pub fn new(common_name: &str) -> Self {
        let key = KeyPair::generate().expect("CA key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("CA params");
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let cert = params.self_signed(&key).expect("self-signed CA");
        Self {
            cert_pem: cert.pem(),
            issuer: Issuer::new(params, key),
        }
    }

    /// A node certificate valid for server and client use, naming `ips` and `dns` as SANs.
    pub fn issue(&self, ips: &[IpAddr], dns: &[&str]) -> Identity {
        self.issue_with(ips, dns, Validity::Current)
    }

    pub fn issue_with(&self, ips: &[IpAddr], dns: &[&str], validity: Validity) -> Identity {
        let key = KeyPair::generate().expect("node key");
        let mut params =
            CertificateParams::new(dns.iter().map(|d| (*d).to_string()).collect::<Vec<_>>())
                .expect("node params");
        params
            .subject_alt_names
            .extend(ips.iter().copied().map(SanType::IpAddress));
        params
            .distinguished_name
            .push(DnType::CommonName, "atomic-node");
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        if let Validity::Expired = validity {
            params.not_before = date_time_ymd(2000, 1, 1);
            params.not_after = date_time_ymd(2001, 1, 1);
        }
        let cert = params.signed_by(&key, &self.issuer).expect("signed node");
        Identity {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }
}

/// Write `ca`'s certificate and `identity` under `dir` and describe them as [`TlsFiles`].
pub fn write_files(dir: &Path, name: &str, ca: &Ca, identity: &Identity) -> TlsFiles {
    let ca_cert = dir.join(format!("{name}-ca.pem"));
    let cert = dir.join(format!("{name}-cert.pem"));
    let key = dir.join(format!("{name}-key.pem"));
    std::fs::write(&ca_cert, &ca.cert_pem).expect("write CA");
    std::fs::write(&cert, &identity.cert_pem).expect("write cert");
    std::fs::write(&key, &identity.key_pem).expect("write key");
    TlsFiles {
        ca_cert,
        cert,
        key,
        server_name: None,
    }
}

/// A CA, a temporary directory, and a node certificate for the loopback address.
pub struct LoopbackPki {
    pub dir: tempfile::TempDir,
    pub ca: Ca,
}

impl LoopbackPki {
    pub fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("tempdir"),
            ca: Ca::new("atomic-test-ca"),
        }
    }

    /// Files for a node valid for `127.0.0.1`, signed by this PKI's CA.
    pub fn node(&self, name: &str) -> TlsFiles {
        let identity = self.ca.issue(&[IpAddr::from([127, 0, 0, 1])], &[]);
        write_files(self.dir.path(), name, &self.ca, &identity)
    }

    /// Files for a node signed by this PKI's CA but expired long ago.
    pub fn expired_node(&self, name: &str) -> TlsFiles {
        let identity = self
            .ca
            .issue_with(&[IpAddr::from([127, 0, 0, 1])], &[], Validity::Expired);
        write_files(self.dir.path(), name, &self.ca, &identity)
    }

    /// Files for a node signed by `other` (a CA the rest of the cluster does not trust),
    /// still trusting this PKI's CA as the verifier root.
    pub fn node_from(&self, other: &Ca, name: &str) -> TlsFiles {
        let identity = other.issue(&[IpAddr::from([127, 0, 0, 1])], &[]);
        write_files(self.dir.path(), name, &self.ca, &identity)
    }

    /// Files for a node valid for another address only (wrong server identity).
    pub fn node_for(&self, name: &str, ip: [u8; 4]) -> TlsFiles {
        let identity = self.ca.issue(&[IpAddr::from(ip)], &[]);
        write_files(self.dir.path(), name, &self.ca, &identity)
    }

    /// Files for a node whose certificate carries only the DNS name `dns`.
    pub fn node_named(&self, name: &str, dns: &str) -> TlsFiles {
        let identity = self.ca.issue(&[], &[dns]);
        write_files(self.dir.path(), name, &self.ca, &identity)
    }
}
