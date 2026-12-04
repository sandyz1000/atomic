//! A stand-in for a worker's shuffle HTTP server.
//!
//! [`StubShuffleServer`] answers `GET .../shuffle/{shuffle}/{map}/{reduce}` with a run of
//! one `(i32, i32)` pair, `(map, tag)`, wire-encoded the way the reduce-side fetcher
//! decodes it. The pair names the map task the request addressed, so a test can tell
//! which map output a reducer actually read. Every request path is recorded.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;

use atomic_data::distributed::WireEncode;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// A loopback shuffle server. Dropping it stops the listener.
pub struct StubShuffleServer {
    addr: SocketAddrV4,
    paths: Arc<Mutex<Vec<String>>>,
    accept_loop: JoinHandle<()>,
}

impl StubShuffleServer {
    /// Starts a server whose replies carry `tag` as the second element of each pair.
    ///
    /// # Errors
    ///
    /// Fails if no loopback port can be bound.
    pub async fn spawn(tag: i32) -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr()?.port());
        let paths = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&paths);
        let accept_loop = tokio::spawn(async move {
            while let Ok((stream, _peer)) = listener.accept().await {
                tokio::spawn(serve(stream, tag, Arc::clone(&log)));
            }
        });
        Ok(Self {
            addr,
            paths,
            accept_loop,
        })
    }

    /// Base URI as a reduce-side fetcher registers it, for example `http://127.0.0.1:4000`.
    pub fn uri(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Map ids requested so far, sorted.
    pub fn requested_maps(&self) -> Vec<usize> {
        let mut maps: Vec<usize> = self
            .paths
            .lock()
            .iter()
            .filter_map(|path| map_id_of(path))
            .collect();
        maps.sort_unstable();
        maps
    }

    /// Stops listening so later connections are refused, as for a dead worker.
    pub fn shutdown(self) {
        self.accept_loop.abort();
    }
}

impl Drop for StubShuffleServer {
    fn drop(&mut self) {
        self.accept_loop.abort();
    }
}

/// The `map` component of a `.../shuffle/{shuffle}/{map}/{reduce}` request target, which
/// the HTTP client may send in origin or absolute form.
fn map_id_of(path: &str) -> Option<usize> {
    let mut parts = path.split('/').skip_while(|part| *part != "shuffle");
    parts.nth(2)?.parse().ok()
}

async fn serve(mut stream: TcpStream, tag: i32, log: Arc<Mutex<Vec<String>>>) {
    let mut pending = Vec::new();
    let mut buf = [0u8; 2048];
    loop {
        while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
            let head: Vec<u8> = pending.drain(..end + 4).collect();
            let head = String::from_utf8_lossy(&head).into_owned();
            let path = head.split_whitespace().nth(1).unwrap_or("").to_string();
            let map_id = map_id_of(&path).map_or(-1, |m| m as i32);
            log.lock().push(path);
            let Ok(body) = vec![(map_id, tag)].encode_wire() else {
                return;
            };
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
            if stream.write_all(head.as_bytes()).await.is_err()
                || stream.write_all(&body).await.is_err()
            {
                return;
            }
        }
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => pending.extend_from_slice(&buf[..n]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_map_id_forms() {
        assert_eq!(map_id_of("/shuffle/3/7/0"), Some(7));
        assert_eq!(map_id_of("http://127.0.0.1:9/shuffle/3/7/0"), Some(7));
        assert_eq!(map_id_of("/health"), None);
    }
}
