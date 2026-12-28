//! Integration coverage for the `healthcheck` subcommand's local probe.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test]
async fn healthcheck_ignores_proxy_environment_for_loopback_ready_probe() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut request = [0u8; 2048];
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    socket.read(&mut request),
                )
                .await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"status\":\"ok\"}",
                    )
                    .await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_opencode-api"))
        .arg("healthcheck")
        .env("PORT", port.to_string())
        .env("HTTP_PROXY", "http://127.0.0.1:1")
        .env("http_proxy", "http://127.0.0.1:1")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .output()
        .await
        .expect("run healthcheck");
    server.abort();
    assert!(
        output.status.success(),
        "healthcheck failed: status={:?} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn healthcheck_rejects_a_not_ready_probe() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut request = [0u8; 2048];
            let _ = socket.read(&mut request).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: 24\r\nConnection: close\r\n\r\n{\"status\":\"unavailable\"}",
                )
                .await;
            let _ = socket.shutdown().await;
        }
    });
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_opencode-api"))
        .arg("healthcheck")
        .env("PORT", port.to_string())
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .output()
        .await
        .expect("run healthcheck");
    server.abort();
    assert!(!output.status.success());
}

#[tokio::test]
async fn healthcheck_fails_when_the_port_is_unreachable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_opencode-api"))
        .arg("healthcheck")
        .env("PORT", port.to_string())
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .output()
        .await
        .expect("run healthcheck");
    assert!(!output.status.success());
}
