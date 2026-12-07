//! Mutual TLS on the shuffle HTTP path and the map-output tracker (T5-08 to T5-11, case i).
//!
//! The TLS identity and the auth token are process-global, so the tests take a lock and set
//! the globals they need before every run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;

use atomic_data::distributed::WireEncode;
use atomic_data::shuffle::cache::{DashMapShuffleCache, ShuffleCache};
use atomic_data::shuffle::error::{NetworkError, ShuffleError};
use atomic_data::shuffle::fetcher::ShuffleFetcher;
use atomic_data::shuffle::map_output::MapOutputError;
use atomic_data::shuffle::{MapOutputTracker, ShuffleConfig, ShuffleManager};
use atomic_data::tls::{TlsContext, TlsError};
use tokio::sync::Mutex;

#[path = "../../../tests/support/pki.rs"]
mod pki;

use pki::{Ca, LoopbackPki};

static GLOBALS: Mutex<()> = Mutex::const_new(());

const TOKEN: &str = "cluster-secret";

fn context(files: &atomic_data::tls::TlsFiles) -> Arc<TlsContext> {
    Arc::new(TlsContext::from_files(files).expect("tls context"))
}

fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    addr
}

/// A shuffle server holding one bucket for shuffle 1, map 0, reduce 0.
fn shuffle_server(tls: Option<Arc<TlsContext>>) -> (ShuffleManager, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache: Arc<dyn ShuffleCache> = Arc::new(DashMapShuffleCache::default());
    cache.insert(
        (1, 0, 0),
        vec![(7_i32, 9_i32)].encode_wire().expect("encode"),
    );
    let config = ShuffleConfig::new(Ipv4Addr::LOCALHOST, dir.path().to_path_buf(), None, false)
        .with_tls(tls);
    (
        ShuffleManager::new(config, cache).expect("shuffle manager"),
        dir,
    )
}

/// A TLS listener that only completes handshakes. Its certificate may be one a real shuffle
/// server would refuse to start with (its own status check verifies the same certificate).
async fn handshake_only_server(tls: Arc<TlsContext>) -> String {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, peer)) = listener.accept().await else {
                return;
            };
            let tls = tls.clone();
            tokio::spawn(async move {
                let _ = tls.accept(&peer.to_string(), stream).await;
            });
        }
    });
    format!("https://127.0.0.1:{port}")
}

fn tracker_for(uri: String) -> Arc<MapOutputTracker> {
    let tracker = Arc::new(MapOutputTracker::default());
    tracker.register_map_outputs(1, vec![Some(uri)]);
    tracker
}

async fn fetch(uri: String) -> Result<Vec<(i32, i32)>, ShuffleError> {
    let fetcher = ShuffleFetcher::new(tracker_for(uri));
    Ok(fetcher.fetch::<i32, i32>(1, 0).await?.collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_shuffle_mtls() {
    let _guard = GLOBALS.lock().await;
    atomic_data::env::set_auth_token(TOKEN.to_string());
    let pki = LoopbackPki::new();
    let tls = context(&pki.node("shuffle"));
    atomic_data::env::set_tls(tls.clone());

    let (server, _dir) = shuffle_server(Some(tls));
    assert!(server.get_server_uri().starts_with("https://"));
    let got = fetch(server.get_server_uri())
        .await
        .expect("fetch over TLS");
    assert_eq!(got, vec![(7, 9)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fetch_downgrade() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    atomic_data::env::set_tls(context(&pki.node("client")));

    let (server, _dir) = shuffle_server(None);
    let err = fetch(server.get_server_uri()).await.expect_err("plaintext");
    assert!(
        matches!(err, ShuffleError::Tls(TlsError::DowngradeRefused { .. })),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_plain_server() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    atomic_data::env::set_tls(context(&pki.node("client")));

    // A server that speaks plaintext although the URI claims https.
    let (server, _dir) = shuffle_server(None);
    let uri = server.get_server_uri().replace("http://", "https://");
    let err = fetch(uri).await.expect_err("plaintext peer");
    assert!(matches!(err, ShuffleError::Tls(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_without_tls() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    let tls = context(&pki.node("shuffle"));
    let (server, _dir) = shuffle_server(Some(tls));

    atomic_data::env::clear_tls();
    let err = fetch(server.get_server_uri()).await.expect_err("no TLS");
    assert!(
        matches!(err, ShuffleError::Tls(TlsError::PeerRequiresTls { .. })),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_foreign_client() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    let (server, _dir) = shuffle_server(Some(context(&pki.node("shuffle"))));

    // A client whose whole identity comes from a CA this cluster does not trust.
    let other = LoopbackPki::new();
    atomic_data::env::set_tls(context(&other.node("client")));
    let err = fetch(server.get_server_uri())
        .await
        .expect_err("foreign CA");
    assert!(matches!(err, ShuffleError::Tls(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_no_client_cert() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    let (server, _dir) = shuffle_server(Some(context(&pki.node("shuffle"))));
    let port = server.server_port;

    // Trusts the server's CA but presents no certificate of its own.
    let roots = {
        let mut store = rustls::RootCertStore::empty();
        let pem = pki.ca.cert_pem.clone();
        for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
            store.add(cert.expect("cert")).expect("root");
        }
        store
    };
    let config = rustls::ClientConfig::builder_with_provider(atomic_data::tls::crypto_provider())
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("connect");
    let name = rustls::pki_types::ServerName::try_from("127.0.0.1").expect("name");
    let outcome = async {
        let mut stream = connector.connect(name, tcp).await?;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        stream
            .write_all(b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
            .await?;
        let mut buf = [0_u8; 16];
        let n = stream.read(&mut buf).await?;
        Ok::<_, std::io::Error>(n)
    }
    .await;
    assert!(
        outcome.is_err() || matches!(outcome, Ok(0)),
        "a client with no certificate must not get a response: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_expired_server() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    let uri = handshake_only_server(context(&pki.expired_node("shuffle"))).await;

    atomic_data::env::set_tls(context(&pki.node("client")));
    let err = fetch(uri).await.expect_err("expired");
    assert!(
        matches!(err, ShuffleError::Tls(TlsError::PeerCertificate { .. })),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_wrong_identity() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    // Signed by the right CA, but valid for another address.
    let uri = handshake_only_server(context(&pki.node_for("shuffle", [10, 9, 9, 9]))).await;

    atomic_data::env::set_tls(context(&pki.node("client")));
    let err = fetch(uri).await.expect_err("wrong SAN");
    assert!(
        matches!(err, ShuffleError::Tls(TlsError::PeerCertificate { .. })),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_shared_name() {
    let _guard = GLOBALS.lock().await;
    let pki = LoopbackPki::new();
    let mut server_files = pki.node_named("shuffle", "atomic-node");
    server_files.server_name = Some("atomic-node".to_string());
    let (server, _dir) = shuffle_server(Some(context(&server_files)));

    // Clients verify the shared name, not the 127.0.0.1 they dial.
    let mut client_files = pki.node_named("client", "atomic-node");
    client_files.server_name = Some("atomic-node".to_string());
    atomic_data::env::set_tls(context(&client_files));
    let got = fetch(server.get_server_uri()).await.expect("shared name");
    assert_eq!(got, vec![(7, 9)]);
}

fn master_with(tls: Option<Arc<TlsContext>>) -> (MapOutputTracker, SocketAddr) {
    let addr = free_addr();
    let master = MapOutputTracker::new_with_tls(true, addr, tls);
    master.register_shuffle(1, 1);
    master
        .register_map_output(1, 0, "https://10.0.0.1:9000".to_string())
        .expect("register output");
    (master, addr)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tracker_mtls() {
    let _guard = GLOBALS.lock().await;
    atomic_data::env::set_auth_token(TOKEN.to_string());
    let pki = LoopbackPki::new();
    let tls = context(&pki.node("tracker"));
    atomic_data::env::clear_tls();
    let (_master, addr) = master_with(Some(tls.clone()));

    let client = MapOutputTracker::new_with_tls(false, addr, Some(tls));
    let uris = client.get_server_uris(1).await.expect("tracker over TLS");
    assert_eq!(uris, vec![Some("https://10.0.0.1:9000".to_string())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tracker_plain() {
    let _guard = GLOBALS.lock().await;
    atomic_data::env::set_auth_token(TOKEN.to_string());
    atomic_data::env::clear_tls();
    let (_master, addr) = master_with(None);

    // A TLS client never falls back to plaintext against a plaintext master.
    let pki = LoopbackPki::new();
    let client = MapOutputTracker::new_with_tls(false, addr, Some(context(&pki.node("client"))));
    let err = client
        .get_server_uris(1)
        .await
        .expect_err("plaintext master");
    assert!(
        matches!(
            err,
            MapOutputError::NetworkError(NetworkError::Tls(TlsError::PeerPlaintext { .. }))
        ),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tracker_foreign() {
    let _guard = GLOBALS.lock().await;
    atomic_data::env::set_auth_token(TOKEN.to_string());
    atomic_data::env::clear_tls();
    let pki = LoopbackPki::new();
    let (_master, addr) = master_with(Some(context(&pki.node("tracker"))));

    let other = Ca::new("other-ca");
    let dir = tempfile::tempdir().expect("tempdir");
    let identity = other.issue(&[[127, 0, 0, 1].into()], &[]);
    let files = pki::write_files(dir.path(), "foreign", &other, &identity);
    let client = MapOutputTracker::new_with_tls(false, addr, Some(context(&files)));
    let err = client.get_server_uris(1).await.expect_err("foreign CA");
    assert!(
        matches!(err, MapOutputError::NetworkError(NetworkError::Tls(_))),
        "{err:?}"
    );
}
