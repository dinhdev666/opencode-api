//! Oracle smoke test: the Node gateway must boot against the fake upstream.
//!
//! During the migration the Node implementation is the executable oracle. This
//! test never skips: missing Node, pnpm or dependencies fail the harness loudly.

mod support;

use std::time::Duration;

use support::dual_gateway::{EnvOverrides, NodeGateway};
use support::fake_upstream::{FakeUpstream, UpstreamScript};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_oracle_serves_health_and_warms_models() {
    let upstream = FakeUpstream::start(UpstreamScript::default()).await;
    let gateway = NodeGateway::start(&upstream, EnvOverrides::default()).await;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build test HTTP client");

    let missing_auth = client
        .get(format!("{}/api/model", upstream.url()))
        .send()
        .await
        .expect("request fake upstream without credentials");
    assert_eq!(
        missing_auth.status(),
        401,
        "missing Basic auth must be rejected"
    );

    let wrong_password = client
        .get(format!("{}/api/model", upstream.url()))
        .basic_auth("opencode", Some("wrong-password"))
        .send()
        .await
        .expect("request fake upstream with wrong credentials");
    assert_eq!(
        wrong_password.status(),
        401,
        "wrong Basic password must be rejected"
    );

    let health = client
        .get(format!("{}/health", gateway.url()))
        .send()
        .await
        .expect("request Node oracle /health");
    assert_eq!(health.status(), 200, "GET /health must answer 200");
    let health_body: serde_json::Value =
        serde_json::from_str(&health.text().await.expect("read /health body"))
            .expect("GET /health must return JSON");
    assert_eq!(health_body["status"], "ok");
    assert_eq!(health_body["service"], "opencode-api");

    let model_request = upstream
        .wait_for_request_matching(
            |request| request.path == "/api/model" && request.authorized,
            Duration::from_secs(10),
        )
        .await
        .expect("fake upstream never saw an authenticated GET /api/model from the Node oracle");
    assert_eq!(model_request.method, "GET");
}
