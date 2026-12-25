use surrealdb::engine::any::{connect, Any};
use surrealdb::opt::auth::Root;
use surrealdb::Surreal;
use tokio::sync::OnceCell;

static MEM_CLIENT: OnceCell<Surreal<Any>> = OnceCell::const_new();

/// Rewrites HTTP endpoints to their WebSocket equivalent.
///
/// SurrealDB keeps attached HTTP sessions in a process-wide map with a fixed cap, and
/// the SDK cannot detach a signed-in HTTP session when a client is dropped. Connecting
/// over HTTP on every reconcile therefore leaks sessions until SurrealDB rejects all new
/// ones with "Method not allowed". WebSocket sessions are freed with their connection.
fn session_safe_endpoint(endpoint: &str) -> String {
    if let Some(rest) = endpoint.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if let Some(rest) = endpoint.strip_prefix("https://") {
        format!("wss://{rest}")
    } else {
        endpoint.to_string()
    }
}

/// Connects to a SurrealDB instance using root credentials.
///
/// `http(s)://` endpoints are connected to over WebSocket, see [`session_safe_endpoint`].
pub async fn connect_instance(
    endpoint: &str,
    username: &str,
    password: &str,
) -> Result<Surreal<Any>, surrealdb::Error> {
    if endpoint.starts_with("mem://") {
        let client = MEM_CLIENT
            .get_or_init(|| async {
                connect("mem://")
                    .await
                    .expect("Failed to initialize in-memory SurrealDB")
            })
            .await;
        return Ok(client.clone());
    }

    let db = connect(session_safe_endpoint(endpoint)).await?;
    db.signin(Root {
        username: username.to_string(),
        password: password.to_string(),
    })
    .await?;
    Ok(db)
}

#[cfg(test)]
mod tests {
    use super::session_safe_endpoint;

    #[test]
    fn http_endpoints_are_rewritten_to_websocket() {
        assert_eq!(session_safe_endpoint("http://db:8000"), "ws://db:8000");
        assert_eq!(session_safe_endpoint("https://db"), "wss://db");
    }

    #[test]
    fn other_endpoints_are_unchanged() {
        for endpoint in ["ws://db:8000", "wss://db", "mem://"] {
            assert_eq!(session_safe_endpoint(endpoint), endpoint);
        }
    }
}
