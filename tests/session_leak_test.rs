//! Regression test for leaked SurrealDB sessions.
//!
//! SurrealDB caps attached HTTP sessions process-wide. The SDK's HTTP engine
//! cannot detach a signed-in session when a client is dropped, so connecting
//! over HTTP on every reconcile eventually exhausts the cap and every later
//! connection fails with "Method not allowed" until SurrealDB is restarted.
//!
//! Requires the `surreal` binary; run with `cargo test -- --ignored`.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use surreal_dbops::surreal::connect_instance;

const SESSION_CAP: usize = 5;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start_server() -> (Server, u16) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let child = Command::new("surreal")
        .args(["start", "--user", "root", "--pass", "root", "--bind"])
        .arg(format!("127.0.0.1:{port}"))
        .arg("memory")
        .env(
            "SURREAL_HTTP_MAX_ATTACHED_SESSIONS",
            SESSION_CAP.to_string(),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("the `surreal` binary must be on PATH");
    let server = Server(child);
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return (server, port);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("SurrealDB did not start");
}

async fn connect_repeatedly(scheme: &str) {
    let (_server, port) = start_server().await;
    let endpoint = format!("{scheme}://127.0.0.1:{port}");
    for attempt in 1..=SESSION_CAP * 3 {
        let db = connect_instance(&endpoint, "root", "root")
            .await
            .unwrap_or_else(|e| panic!("{scheme} connection {attempt} failed: {e}"));
        db.query("INFO FOR ROOT").await.unwrap().check().unwrap();
        drop(db);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires the surreal binary"]
async fn http_endpoint_does_not_exhaust_sessions() {
    connect_repeatedly("http").await;
}

#[tokio::test]
#[ignore = "requires the surreal binary"]
async fn ws_endpoint_does_not_exhaust_sessions() {
    connect_repeatedly("ws").await;
}
