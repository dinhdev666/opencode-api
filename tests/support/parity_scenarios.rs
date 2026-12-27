//! Shared scenario definitions for the differential parity suite and the
//! Node-independent golden replay. Each scenario is one black-box conversation
//! against a scripted fake OpenCode HTTP server.

use std::time::Duration;

use serde_json::{json, Value};

use base64::Engine as _;

use super::dual_gateway::{PARITY_API_KEY, PARITY_INSTANCE_ID};
use super::fake_upstream::{
    ScriptBody, ScriptedResponse, ScriptedRoute, SseAction, UpstreamScript,
};
use super::parity::{AuthMode, RequestSpec, Scenario};

pub const CHAT_MODEL: &str = "opencode/big-pickle";
pub const REASONING_MODEL: &str = "opencode/deepseek-v4.1-flash-free";
pub const SESSION_ID: &str = "ses_test";

/// One upstream SSE event envelope (`type` + `data`).
pub fn event(kind: &str, data: Value) -> SseAction {
    SseAction::data(json!({ "type": kind, "data": data }))
}

/// Wait until `count` prompt requests for `session_id` reached the fake.
pub fn await_prompt(session_id: &str, count: usize) -> SseAction {
    SseAction::AwaitRequest {
        path_prefix: format!("/api/session/{session_id}/prompt"),
        count,
        timeout: Duration::from_secs(10),
    }
}

/// A plain text turn: one step, optional reasoning, text deltas, usage, finish.
pub fn text_turn(
    session_id: &str,
    assistant_id: &str,
    reasoning: &[&str],
    text: &[&str],
    finish: &str,
) -> Vec<SseAction> {
    let mut actions = Vec::new();
    actions.push(event(
        "session.step.started",
        json!({
            "sessionID": session_id,
            "assistantMessageID": assistant_id,
            "agent": "build",
            "model": { "providerID": "opencode", "id": "big-pickle" },
            "started": 0
        }),
    ));
    if !reasoning.is_empty() {
        actions.push(event(
            "session.reasoning.started",
            json!({ "sessionID": session_id, "assistantMessageID": assistant_id, "ordinal": 0 }),
        ));
        for chunk in reasoning {
            actions.push(event(
                "session.reasoning.delta",
                json!({
                    "sessionID": session_id,
                    "assistantMessageID": assistant_id,
                    "ordinal": 0,
                    "delta": chunk
                }),
            ));
        }
    }
    actions.push(event(
        "session.text.started",
        json!({ "sessionID": session_id, "assistantMessageID": assistant_id, "ordinal": 0 }),
    ));
    for chunk in text {
        actions.push(event(
            "session.text.delta",
            json!({
                "sessionID": session_id,
                "assistantMessageID": assistant_id,
                "ordinal": 0,
                "delta": chunk
            }),
        ));
    }
    actions.push(event(
        "session.step.ended",
        json!({
            "sessionID": session_id,
            "assistantMessageID": assistant_id,
            "finish": finish,
            "tokens": {
                "input": 12,
                "output": 9,
                "reasoning": if reasoning.is_empty() { 0 } else { 3 },
                "cache": { "read": 0, "write": 0 }
            }
        }),
    ));
    actions.push(event(
        "session.execution.succeeded",
        json!({ "sessionID": session_id, "assistantMessageID": assistant_id }),
    ));
    actions
}

/// Default script with a working session lifecycle and the given event stream.
pub fn session_script(sse_actions: Vec<SseAction>) -> UpstreamScript {
    UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session").respond(ScriptedResponse::ok(
                json!({ "data": { "id": SESSION_ID } }),
            )),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_test/prompt").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "prompt_ack" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_test/interrupt").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "interrupt_ack" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_test").respond(ScriptedResponse::ok(
                json!({ "data": { "id": SESSION_ID } }),
            )),
        )
        .route(
            ScriptedRoute::exact("GET", "/api/session/ses_test/message")
                .respond(ScriptedResponse::ok(json!({ "data": [] }))),
        )
        .route(
            ScriptedRoute::exact("GET", "/api/event").respond(ScriptedResponse::sse(sse_actions)),
        )
}

/// Standard one-turn script for `ses_test`.
pub fn simple_turn_script(text: &[&str]) -> UpstreamScript {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
    ];
    actions.extend(text_turn(SESSION_ID, "msg_a1", &[], text, "stop"));
    actions.push(SseAction::HoldOpen);
    session_script(actions)
}

/// 1x1 transparent PNG used by the media scenarios.
pub fn png_bytes() -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==")
        .expect("fixture PNG base64")
}

fn png_data_uri() -> String {
    format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(png_bytes())
    )
}

pub fn chat_body(stream: bool) -> Value {
    let mut body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "Say hello." }]
    });
    if stream {
        body["stream"] = json!(true);
    }
    body
}

pub fn responses_body(stream: bool) -> Value {
    let mut body = json!({
        "model": CHAT_MODEL,
        "instructions": "Be concise.",
        "input": "Say hello."
    });
    if stream {
        body["stream"] = json!(true);
    }
    body
}

pub fn anthropic_body(stream: bool) -> Value {
    let mut body = json!({
        "model": CHAT_MODEL,
        "max_tokens": 64,
        "messages": [{ "role": "user", "content": "Say hello." }]
    });
    if stream {
        body["stream"] = json!(true);
    }
    body
}

// ---------------------------------------------------------------------------
// Chat scenarios
// ---------------------------------------------------------------------------

pub fn chat_buffered() -> Scenario {
    Scenario::new(
        "chat_buffered",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .capture_metrics()
}

pub fn chat_streamed() -> Scenario {
    let mut body = chat_body(true);
    body["stream_options"] = json!({ "include_usage": true });
    Scenario::new(
        "chat_streamed",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .capture_metrics()
}

pub fn chat_reasoning_streamed() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
    ];
    actions.extend(text_turn(
        SESSION_ID,
        "msg_a1",
        &["Think ", "first."],
        &["Hello", " world"],
        "stop",
    ));
    actions.push(SseAction::HoldOpen);
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{ "role": "user", "content": "Say hello." }],
        "stream": true,
        "reasoning_effort": "high"
    });
    Scenario::new(
        "chat_reasoning_streamed",
        session_script(actions),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_tools_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "What is the weather in Hanoi?" }],
        "tools": [{
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "Get the weather for a city.",
                "parameters": {
                    "type": "object",
                    "properties": { "city": { "type": "string" } },
                    "required": ["city"]
                }
            }
        }]
    });
    Scenario::new(
        "chat_tools_buffered",
        simple_turn_script(&[
            "Let me check. [[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Hanoi\"}}[[/OPENCODE_TOOL_CALL]]",
        ]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_stop_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "Say hello." }],
        "stop": ["\n\n", "STOP"]
    });
    Scenario::new(
        "chat_stop_buffered",
        simple_turn_script(&["Hello", "\n\nWorld"]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_response_format_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "Return JSON." }],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "greeting",
                "schema": {
                    "type": "object",
                    "properties": { "hello": { "type": "string" } },
                    "required": ["hello"]
                }
            }
        }
    });
    Scenario::new(
        "chat_response_format_buffered",
        simple_turn_script(&["{\"hello\":\"world\"}"]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_session_reuse() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
    ];
    actions.extend(text_turn(
        SESSION_ID,
        "msg_a1",
        &[],
        &["Hello", " world"],
        "stop",
    ));
    actions.push(await_prompt(SESSION_ID, 2));
    actions.extend(text_turn(
        SESSION_ID,
        "msg_a2",
        &[],
        &["Second", " answer"],
        "stop",
    ));
    actions.push(SseAction::HoldOpen);

    let second = json!({
        "model": CHAT_MODEL,
        "messages": [
            { "role": "user", "content": "Say hello." },
            { "role": "assistant", "content": "Hello world" },
            { "role": "user", "content": "Again." }
        ]
    });
    Scenario::new(
        "chat_session_reuse",
        session_script(actions),
        vec![
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::post("/v1/chat/completions").json(second),
            RequestSpec::get("/admin/sessions"),
        ],
    )
    .capture_metrics()
}

pub fn chat_persist() -> Scenario {
    Scenario::new(
        "chat_persist",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .env_set("OPENCODE_SESSION_PERSIST", "true")
    .settle_ms(1500)
}

pub fn chat_stateless() -> Scenario {
    Scenario::new(
        "chat_stateless",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .env_set("OPENCODE_SESSION_CACHE", "false")
    .env_set("OPENCODE_SESSION_PERSIST", "true")
    .settle_ms(300)
}

pub fn chat_fallback() -> Scenario {
    let script = UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_primary" } })))
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_fallback" } }))),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_primary/prompt").respond(
                ScriptedResponse::json(
                    503,
                    json!({ "type": "ServiceUnavailableError", "message": "Model is unavailable", "status": 503 }),
                ),
            ),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_fallback/prompt")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "prompt_ack" } }))),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_primary")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_primary" } }))),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_fallback")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_fallback" } }))),
        )
        .route(
            ScriptedRoute::exact("GET", "/api/event").respond(ScriptedResponse::sse({
                let mut actions = vec![
                    event("server.connected", json!({})),
                    await_prompt("ses_primary", 1),
                    await_prompt("ses_fallback", 1),
                ];
                actions.extend(text_turn("ses_fallback", "msg_fb1", &[], &["Fallback", " answer"], "stop"));
                actions.push(SseAction::HoldOpen);
                actions
            })),
        );
    Scenario::new(
        "chat_fallback",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .env_set(
        "OPENCODE_MODEL_FALLBACKS",
        json!({ CHAT_MODEL: [REASONING_MODEL] }).to_string(),
    )
    .settle_ms(300)
}

// ---------------------------------------------------------------------------
// Responses scenarios
// ---------------------------------------------------------------------------

pub fn responses_buffered() -> Scenario {
    Scenario::new(
        "responses_buffered",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/responses").json(responses_body(false))],
    )
}

pub fn responses_streamed() -> Scenario {
    Scenario::new(
        "responses_streamed",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/responses").json(responses_body(true))],
    )
}

pub fn responses_input_tokens() -> Scenario {
    Scenario::new(
        "responses_input_tokens",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/responses/input_tokens").json(json!({
            "model": CHAT_MODEL,
            "instructions": "Be concise.",
            "input": "Say hello."
        }))],
    )
}

// ---------------------------------------------------------------------------
// Anthropic scenarios
// ---------------------------------------------------------------------------

pub fn anthropic_buffered() -> Scenario {
    Scenario::new(
        "anthropic_buffered",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/messages").json(anthropic_body(false))],
    )
}

pub fn anthropic_streamed() -> Scenario {
    Scenario::new(
        "anthropic_streamed",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/messages").json(anthropic_body(true))],
    )
}

pub fn anthropic_count_tokens() -> Scenario {
    Scenario::new(
        "anthropic_count_tokens",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/messages/count_tokens").json(json!({
            "model": CHAT_MODEL,
            "messages": [{ "role": "user", "content": "Count these tokens." }]
        }))],
    )
}

// ---------------------------------------------------------------------------
// Operations scenarios
// ---------------------------------------------------------------------------

pub fn operations_root_health() -> Scenario {
    Scenario::new(
        "operations_root_health",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/"),
            RequestSpec::get("/health"),
            RequestSpec::get("/healthz"),
            RequestSpec::get("/ready"),
        ],
    )
    .warmup_ms(200)
}

pub fn operations_admin_config() -> Scenario {
    Scenario::new(
        "operations_admin_config",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/admin/config"),
            RequestSpec::get("/admin/status"),
            RequestSpec::get("/admin/models"),
            RequestSpec::get("/admin/events"),
        ],
    )
    .warmup_ms(200)
    .capture_metrics()
}

pub fn operations_admin_config_overrides() -> Scenario {
    Scenario::new(
        "operations_admin_config_overrides",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/admin/config"),
            RequestSpec::get("/v1/models"),
        ],
    )
    .env_set("OPENCODE_RATE_LIMIT_RPM", "120")
    .env_set("OPENCODE_RATE_LIMIT_BURST", "0")
    .env_set(
        "OPENCODE_CORS_ORIGINS",
        "https://example.test,https://second.test",
    )
    .env_set("OPENCODE_AGENT", "plan")
    .env_set("OPENCODE_AGENT_MAX_STEPS", "4")
    .env_set("OPENCODE_SESSION_TTL_MS", "60000")
    .env_set("OPENCODE_SESSION_MAX", "32")
    .env_set(
        "OPENCODE_MODEL_ALIASES",
        json!({ "gpt-4o": CHAT_MODEL }).to_string(),
    )
    .env_set("OPENCODE_ALLOWED_MODELS", CHAT_MODEL)
    .env_set("OPENCODE_REASONING_DEFAULT", "always")
    .env_set("OPENCODE_REASONING_FIELD", "both")
    .env_set("OPENCODE_SSE_HEARTBEAT_MS", "2000")
    .env_set("OPENCODE_MAX_ATTACHMENTS", "4")
    .env_set("OPENCODE_MAX_ATTACHMENT_BYTES", "4096")
    .env_set("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "0")
}

pub fn operations_drain() -> Scenario {
    Scenario::new(
        "operations_drain",
        UpstreamScript::default(),
        vec![
            RequestSpec::post("/admin/drain"),
            RequestSpec::get("/ready"),
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::post("/admin/drain"),
            RequestSpec::post("/admin/resume"),
            RequestSpec::get("/ready"),
        ],
    )
    .warmup_ms(200)
}

pub fn operations_models() -> Scenario {
    Scenario::new(
        "operations_models",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/v1/models"),
            RequestSpec::get("/v1/models/opencode/big-pickle"),
            RequestSpec::get("/v1/models/big-pickle"),
            RequestSpec::get("/v1/models/nope"),
            RequestSpec::get("/v1/models?refresh=true"),
            RequestSpec::post("/admin/models/refresh"),
        ],
    )
    .warmup_ms(150)
}

pub fn operations_completions_buffered() -> Scenario {
    Scenario::new(
        "operations_completions_buffered",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/completions").json(json!({
            "model": CHAT_MODEL,
            "prompt": "Say hello."
        }))],
    )
}

pub fn operations_completions_streamed() -> Scenario {
    Scenario::new(
        "operations_completions_streamed",
        simple_turn_script(&["Hello", " world"]),
        vec![RequestSpec::post("/v1/completions").json(json!({
            "model": CHAT_MODEL,
            "prompt": "Say hello.",
            "stream": true,
            "stream_options": { "include_usage": true }
        }))],
    )
}

pub fn operations_embeddings() -> Scenario {
    Scenario::new(
        "operations_embeddings",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/embeddings").json(json!({
            "model": "text-embedding-3-small",
            "input": "hello"
        }))],
    )
}

pub fn operations_metrics() -> Scenario {
    Scenario::new(
        "operations_metrics",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::get("/metrics"),
        ],
    )
    .capture_metrics()
}

// ---------------------------------------------------------------------------
// Error scenarios
// ---------------------------------------------------------------------------

pub fn errors_auth() -> Scenario {
    Scenario::new(
        "errors_auth",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/v1/models").no_auth(),
            RequestSpec::get("/v1/models").auth(AuthMode::Bearer("sk-wrong".to_owned())),
            RequestSpec::get("/v1/models").auth(AuthMode::BasicKey("sk-wrong".to_owned())),
            RequestSpec::get("/v1/models").header("authorization", PARITY_API_KEY),
            RequestSpec::get("/v1/models").auth(AuthMode::XApiKey(PARITY_API_KEY.to_owned())),
            RequestSpec::get("/v1/models").auth(AuthMode::BasicKey(PARITY_API_KEY.to_owned())),
        ],
    )
}

pub fn errors_not_found_and_validation() -> Scenario {
    Scenario::new(
        "errors_not_found_and_validation",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/does-not-exist"),
            RequestSpec::post("/v1/chat/completions").json(json!({
                "model": "nope",
                "messages": [{ "role": "user", "content": "hi" }]
            })),
            RequestSpec::post("/v1/chat/completions").json(json!({
                "model": CHAT_MODEL,
                "messages": []
            })),
            RequestSpec::post("/v1/chat/completions").json(json!({
                "model": CHAT_MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "logprobs": true
            })),
            RequestSpec::post("/v1/chat/completions").json(json!({
                "model": CHAT_MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{
                    "type": "function",
                    "function": { "name": "f", "parameters": { "type": "object" }, "strict": true }
                }]
            })),
            RequestSpec::post("/v1/messages").json(json!({
                "model": CHAT_MODEL,
                "max_tokens": 0,
                "messages": [{ "role": "user", "content": "hi" }]
            })),
            RequestSpec::post("/v1/messages").json(json!({
                "model": CHAT_MODEL,
                "max_tokens": 16,
                "messages": [{ "role": "user", "content": "hi" }],
                "thinking": { "type": "enabled" }
            })),
            RequestSpec::post("/v1/responses").json(json!({
                "model": CHAT_MODEL,
                "input": "hi",
                "previous_response_id": "resp_123"
            })),
            RequestSpec::post("/v1/chat/completions")
                .raw("{not json")
                .header("content-type", "application/json"),
            RequestSpec::post("/v1/chat/completions")
                .json(chat_body(false))
                .header("content-type", "text/plain"),
            RequestSpec::post("/v1/chat/completions").header("content-type", "application/json"),
        ],
    )
}

// ---------------------------------------------------------------------------
// Security scenarios
// ---------------------------------------------------------------------------

pub fn security_admin_keys() -> Scenario {
    Scenario::new(
        "security_admin_keys",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/admin/config"),
            RequestSpec::get("/admin/config").auth(AuthMode::XApiKey("sk-parity-admin".to_owned())),
            RequestSpec::get("/v1/models").auth(AuthMode::XApiKey("sk-parity-admin".to_owned())),
            RequestSpec::get("/admin/config").auth(AuthMode::Bearer("sk-parity-admin".to_owned())),
        ],
    )
    .env_set("OPENCODE_ADMIN_API_KEYS", "sk-parity-admin")
}

pub fn security_cors() -> Scenario {
    Scenario::new(
        "security_cors",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/health").header("origin", "https://example.test"),
            RequestSpec::get("/health").header("origin", "https://evil.test"),
            RequestSpec::new("OPTIONS", "/v1/chat/completions")
                .no_auth()
                .header("origin", "https://example.test")
                .header("access-control-request-method", "POST")
                .header(
                    "access-control-request-headers",
                    "authorization,content-type",
                ),
        ],
    )
    .env_set("OPENCODE_CORS_ORIGINS", "https://example.test")
}

pub fn security_metrics_token() -> Scenario {
    Scenario::new(
        "security_metrics_token",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/metrics").no_auth(),
            RequestSpec::get("/metrics").header("authorization", "Bearer sk-metrics-token"),
            RequestSpec::get("/metrics"),
        ],
    )
    .env_set("OPENCODE_METRICS_TOKEN", "sk-metrics-token")
    .env_set("OPENCODE_METRICS_PUBLIC", "true")
}

pub fn security_rate_limit() -> Scenario {
    Scenario::new(
        "security_rate_limit",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/v1/models"),
            RequestSpec::get("/v1/models"),
            RequestSpec::get("/v1/models"),
        ],
    )
    .env_set("OPENCODE_RATE_LIMIT_RPM", "60")
    .env_set("OPENCODE_RATE_LIMIT_BURST", "1")
}

pub fn security_key_policy_models() -> Scenario {
    Scenario::new(
        "security_key_policy_models",
        UpstreamScript::default(),
        vec![
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::get("/v1/models"),
        ],
    )
    .env_set(
        "OPENCODE_KEY_POLICIES",
        json!({ PARITY_API_KEY: { "models": [REASONING_MODEL] } }).to_string(),
    )
}

pub fn security_media_ssrf() -> Scenario {
    let script = UpstreamScript::default().json_route("GET", "/media.png", 200, json!({}));
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Describe this image." },
                { "type": "image_url", "image_url": { "url": "{{UPSTREAM_URL}}/media.png" } }
            ]
        }]
    });
    Scenario::new(
        "security_media_ssrf",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn security_local_files_disabled() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Read this file." },
                { "type": "document", "document": { "path": "/etc/hosts" } }
            ]
        }]
    });
    Scenario::new(
        "security_local_files_disabled",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_stop_streamed() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "Say hello." }],
        "stop": ["\n\n"],
        "stream": true
    });
    Scenario::new(
        "chat_stop_streamed",
        simple_turn_script(&["Hello", "\n", "\nWorld"]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
}

pub fn chat_disconnect_stream() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        event(
            "session.step.started",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "big-pickle" }
            }),
        ),
        event(
            "session.text.started",
            json!({ "sessionID": SESSION_ID, "assistantMessageID": "msg_a1", "ordinal": 0 }),
        ),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "Partial"
            }),
        ),
        SseAction::HoldOpen,
    ];
    actions.push(SseAction::Close);
    Scenario::new(
        "chat_disconnect_stream",
        session_script(actions),
        vec![RequestSpec::post("/v1/chat/completions")
            .json(chat_body(true))
            .drop_after(Duration::from_millis(120))],
    )
    .settle_ms(500)
    .capture_metrics()
}

pub fn chat_malformed_frames() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        SseAction::Raw("data: {not-json\n\n".to_owned()),
        SseAction::Raw("data: null\n\n".to_owned()),
        SseAction::Raw("data: [1,2]\n\n".to_owned()),
        SseAction::Raw(": heartbeat\n\n".to_owned()),
    ];
    actions.extend(text_turn(
        SESSION_ID,
        "msg_a1",
        &[],
        &["Hello", " world"],
        "stop",
    ));
    actions.push(SseAction::HoldOpen);
    Scenario::new(
        "chat_malformed_frames",
        session_script(actions),
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .capture_metrics()
}

pub fn chat_sse_reconnect_grace() -> Scenario {
    let first = ScriptedResponse::sse(vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        event(
            "session.step.started",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "big-pickle" }
            }),
        ),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "Hel"
            }),
        ),
        SseAction::Close,
    ]);
    let second = ScriptedResponse::sse({
        let actions = vec![
            event("server.connected", json!({})),
            SseAction::delay(Duration::from_millis(80)),
            event(
                "session.text.delta",
                json!({
                    "sessionID": SESSION_ID,
                    "assistantMessageID": "msg_a1",
                    "ordinal": 0,
                    "delta": "lo"
                }),
            ),
            event(
                "session.step.ended",
                json!({
                    "sessionID": SESSION_ID,
                    "assistantMessageID": "msg_a1",
                    "finish": "stop",
                    "tokens": {
                        "input": 12,
                        "output": 9,
                        "reasoning": 0,
                        "cache": { "read": 0, "write": 0 }
                    }
                }),
            ),
            event(
                "session.execution.succeeded",
                json!({ "sessionID": SESSION_ID, "assistantMessageID": "msg_a1" }),
            ),
            SseAction::HoldOpen,
        ];
        actions
    });
    let mut script = session_script(vec![]);
    script = script.route(
        ScriptedRoute::exact("GET", "/api/event")
            .respond(first)
            .respond(second),
    );
    Scenario::new(
        "chat_sse_reconnect_grace",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .settle_ms(300)
    .capture_metrics()
}

pub fn chat_sse_grace_expired() -> Scenario {
    let first = ScriptedResponse::sse(vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        event(
            "session.step.started",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "big-pickle" }
            }),
        ),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "Hel"
            }),
        ),
        SseAction::Close,
    ]);
    let second = ScriptedResponse::sse(vec![
        event("server.connected", json!({})),
        SseAction::HoldOpen,
    ]);
    let script = session_script(vec![]).route(
        ScriptedRoute::exact("GET", "/api/event")
            .respond(first)
            .respond(second),
    );
    Scenario::new(
        "chat_sse_grace_expired",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(true))],
    )
    .env_set("OPENCODE_EVENT_GRACE_MS", "600")
    .settle_ms(300)
}

pub fn chat_fresh_session_second_conversation() -> Scenario {
    let script = UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session")
                .respond(ScriptedResponse::ok(
                    json!({ "data": { "id": "ses_first" } }),
                ))
                .respond(ScriptedResponse::ok(
                    json!({ "data": { "id": "ses_second" } }),
                )),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_first/prompt").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "prompt_ack" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_second/prompt").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "prompt_ack" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_first").respond(ScriptedResponse::ok(
                json!({ "data": { "id": "ses_first" } }),
            )),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_second").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "ses_second" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("GET", "/api/event").respond(ScriptedResponse::sse({
                let mut actions = vec![
                    event("server.connected", json!({})),
                    await_prompt("ses_first", 1),
                ];
                actions.extend(text_turn(
                    "ses_first",
                    "msg_f1",
                    &[],
                    &["First", " answer"],
                    "stop",
                ));
                actions.push(await_prompt("ses_second", 1));
                actions.extend(text_turn(
                    "ses_second",
                    "msg_s1",
                    &[],
                    &["Second", " answer"],
                    "stop",
                ));
                actions.push(SseAction::HoldOpen);
                actions
            })),
        );
    let first = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "First question." }]
    });
    let second = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "Different question." }]
    });
    Scenario::new(
        "chat_fresh_session_second_conversation",
        script,
        vec![
            RequestSpec::post("/v1/chat/completions").json(first),
            RequestSpec::post("/v1/chat/completions").json(second),
            RequestSpec::get("/admin/sessions"),
        ],
    )
}

pub fn chat_session_stale_replay() -> Scenario {
    let script = UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_old" } })))
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_new" } }))),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_old/prompt")
                .respond(ScriptedResponse::ok(
                    json!({ "data": { "id": "prompt_ack" } }),
                ))
                .respond(ScriptedResponse::json(
                    404,
                    json!({ "type": "not_found", "message": "Session not found" }),
                )),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_new/prompt").respond(
                ScriptedResponse::ok(json!({ "data": { "id": "prompt_ack" } })),
            ),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_old")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_old" } }))),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_new")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": "ses_new" } }))),
        )
        .route(
            ScriptedRoute::exact("GET", "/api/event").respond(ScriptedResponse::sse({
                let mut actions = vec![
                    event("server.connected", json!({})),
                    await_prompt("ses_old", 1),
                ];
                actions.extend(text_turn(
                    "ses_old",
                    "msg_a1",
                    &[],
                    &["Hello", " world"],
                    "stop",
                ));
                actions.push(await_prompt("ses_old", 2));
                actions.push(await_prompt("ses_new", 1));
                actions.extend(text_turn(
                    "ses_new",
                    "msg_n1",
                    &[],
                    &["Fresh", " answer"],
                    "stop",
                ));
                actions.push(SseAction::HoldOpen);
                actions
            })),
        );
    let second = json!({
        "model": CHAT_MODEL,
        "messages": [
            { "role": "user", "content": "Say hello." },
            { "role": "assistant", "content": "Hello world" },
            { "role": "user", "content": "Again." }
        ]
    });
    Scenario::new(
        "chat_session_stale_replay",
        script,
        vec![
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::post("/v1/chat/completions").json(second),
            RequestSpec::get("/admin/sessions"),
        ],
    )
    .settle_ms(300)
}

pub fn chat_remote_media_allowed() -> Scenario {
    let script = simple_turn_script(&["I see a tiny image."]).route(
        ScriptedRoute::exact("GET", "/media.png").public().respond(
            ScriptedResponse::new(200, ScriptBody::Bytes(png_bytes()))
                .header("content-type", "image/png"),
        ),
    );
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Describe this image." },
                { "type": "image_url", "image_url": { "url": "{{UPSTREAM_URL}}/media.png" } }
            ]
        }]
    });
    Scenario::new(
        "chat_remote_media_allowed",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", "true")
}

pub fn chat_attachment_count_cap() -> Scenario {
    let uri = png_data_uri();
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Two images." },
                { "type": "image_url", "image_url": { "url": uri } },
                { "type": "image_url", "image_url": { "url": uri } }
            ]
        }]
    });
    Scenario::new(
        "chat_attachment_count_cap",
        simple_turn_script(&["One image."]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_MAX_ATTACHMENTS", "1")
    .capture_metrics()
}

pub fn chat_attachment_bytes_cap() -> Scenario {
    let uri = png_data_uri();
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "One image." },
                { "type": "image_url", "image_url": { "url": uri } }
            ]
        }]
    });
    Scenario::new(
        "chat_attachment_bytes_cap",
        simple_turn_script(&["No image."]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_MAX_ATTACHMENT_BYTES", "10")
    .capture_metrics()
}

pub fn responses_tools_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "input": "What is the weather in Hanoi?",
        "tools": [{
            "type": "function",
            "name": "get_weather",
            "description": "Get the weather for a city.",
            "parameters": {
                "type": "object",
                "properties": { "city": { "type": "string" } },
                "required": ["city"]
            }
        }]
    });
    Scenario::new(
        "responses_tools_buffered",
        simple_turn_script(&[
            "[[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Hanoi\"}}[[/OPENCODE_TOOL_CALL]]",
        ]),
        vec![RequestSpec::post("/v1/responses").json(body)],
    )
}

pub fn anthropic_tools_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "max_tokens": 64,
        "messages": [{ "role": "user", "content": "What is the weather in Hanoi?" }],
        "tools": [{
            "name": "get_weather",
            "description": "Get the weather for a city.",
            "input_schema": {
                "type": "object",
                "properties": { "city": { "type": "string" } },
                "required": ["city"]
            }
        }]
    });
    Scenario::new(
        "anthropic_tools_buffered",
        simple_turn_script(&[
            "[[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Hanoi\"}}[[/OPENCODE_TOOL_CALL]]",
        ]),
        vec![RequestSpec::post("/v1/messages").json(body)],
    )
}

pub fn anthropic_stop_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "max_tokens": 64,
        "messages": [{ "role": "user", "content": "Say hello." }],
        "stop_sequences": ["\n\n"]
    });
    Scenario::new(
        "anthropic_stop_buffered",
        simple_turn_script(&["Hello", "\n\nWorld"]),
        vec![RequestSpec::post("/v1/messages").json(body)],
    )
}

pub fn anthropic_thinking_streamed() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
    ];
    actions.extend(text_turn(
        SESSION_ID,
        "msg_a1",
        &["Think ", "first."],
        &["Hello", " world"],
        "stop",
    ));
    actions.push(SseAction::HoldOpen);
    let body = json!({
        "model": REASONING_MODEL,
        "max_tokens": 128,
        "messages": [{ "role": "user", "content": "Say hello." }],
        "thinking": { "type": "adaptive" },
        "stream": true
    });
    Scenario::new(
        "anthropic_thinking_streamed",
        session_script(actions),
        vec![RequestSpec::post("/v1/messages").json(body)],
    )
}

pub fn operations_admin_actions() -> Scenario {
    Scenario::new(
        "operations_admin_actions",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/admin/events"),
            RequestSpec::post("/admin/events/reconnect"),
            RequestSpec::get("/admin/events").delay_before(Duration::from_millis(400)),
            RequestSpec::post("/admin/models/refresh"),
            RequestSpec::get("/admin/turns"),
            RequestSpec::delete("/admin/turns/by-request/unknown-id"),
            RequestSpec::delete("/admin/turns/unknown-turn"),
            RequestSpec::get("/admin/usage"),
            RequestSpec::delete("/admin/usage"),
            RequestSpec::post("/admin/upstream/restart"),
        ],
    )
    .env_set("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "0")
    .warmup_ms(200)
    .settle_ms(250)
}

pub fn operations_usage_ledger() -> Scenario {
    Scenario::new(
        "operations_usage_ledger",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::get("/admin/usage"),
        ],
    )
    .env_set("OPENCODE_USAGE_LEDGER_PATH", "{{DATA_DIR}}/usage.jsonl")
    .settle_ms(250)
}

pub fn operations_metrics_disabled() -> Scenario {
    Scenario::new(
        "operations_metrics_disabled",
        UpstreamScript::default(),
        vec![RequestSpec::get("/metrics")],
    )
    .env_set("OPENCODE_METRICS_ENABLED", "false")
}

pub fn errors_upstream_free_limit() -> Scenario {
    let script = UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session").respond(ScriptedResponse::ok(
                json!({ "data": { "id": SESSION_ID } }),
            )),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_test/prompt").respond(
                ScriptedResponse::json(
                    429,
                    json!({
                        "type": "provider.free-limit",
                        "status": 429,
                        "message": "Free usage limit reached. Try again later.",
                        "retryAfterMs": 57704000
                    }),
                ),
            ),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_test").respond(ScriptedResponse::ok(
                json!({ "data": { "id": SESSION_ID } }),
            )),
        );
    Scenario::new(
        "errors_upstream_free_limit",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .settle_ms(300)
}

pub fn errors_upstream_unavailable() -> Scenario {
    let script = UpstreamScript::default()
        .route(
            ScriptedRoute::exact("POST", "/api/session")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": SESSION_ID } }))),
        )
        .route(
            ScriptedRoute::exact("POST", "/api/session/ses_test/prompt").respond(
                ScriptedResponse::json(
                    503,
                    json!({ "type": "ServiceUnavailableError", "message": "Model is unavailable", "status": 503 }),
                ),
            ),
        )
        .route(
            ScriptedRoute::exact("DELETE", "/api/session/ses_test")
                .respond(ScriptedResponse::ok(json!({ "data": { "id": SESSION_ID } }))),
        );
    Scenario::new(
        "errors_upstream_unavailable",
        script,
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(false))],
    )
    .settle_ms(300)
}

pub fn errors_body_limit() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{ "role": "user", "content": "x".repeat(2000) }]
    });
    Scenario::new(
        "errors_body_limit",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_MAX_BODY_BYTES", "1024")
}

pub fn security_remote_media_disabled() -> Scenario {
    let body = json!({
        "model": REASONING_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Describe this image." },
                { "type": "image_url", "image_url": { "url": "{{UPSTREAM_URL}}/media.png" } }
            ]
        }]
    });
    Scenario::new(
        "security_remote_media_disabled",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", "false")
}

pub fn security_idempotency() -> Scenario {
    Scenario::new(
        "security_idempotency",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/chat/completions")
                .header("idempotency-key", "idem-1")
                .request_id("parity-request-0001")
                .json(chat_body(false)),
            RequestSpec::post("/v1/chat/completions")
                .header("idempotency-key", "idem-1")
                .request_id("parity-request-0002")
                .json(chat_body(false)),
            RequestSpec::post("/v1/chat/completions")
                .header("idempotency-key", "idem-1")
                .request_id("parity-request-0003")
                .json(json!({
                    "model": CHAT_MODEL,
                    "messages": [{ "role": "user", "content": "Different body." }]
                })),
        ],
    )
    .env_set(
        "OPENCODE_IDEMPOTENCY_PATH",
        "{{DATA_DIR}}/idempotency.jsonl",
    )
    .settle_ms(300)
}

pub fn security_idempotency_stream() -> Scenario {
    let mut body = chat_body(true);
    body["stream_options"] = json!({ "include_usage": true });
    Scenario::new(
        "security_idempotency_stream",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/chat/completions")
                .header("idempotency-key", "idem-sse")
                .request_id("parity-request-0101")
                .json(body.clone()),
            RequestSpec::post("/v1/chat/completions")
                .header("idempotency-key", "idem-sse")
                .request_id("parity-request-0102")
                .json(body),
        ],
    )
    .env_set(
        "OPENCODE_IDEMPOTENCY_PATH",
        "{{DATA_DIR}}/idempotency.jsonl",
    )
    .settle_ms(300)
}

pub fn security_prototype_poisoning() -> Scenario {
    Scenario::new(
        "security_prototype_poisoning",
        UpstreamScript::default(),
        vec![
            RequestSpec::post("/v1/chat/completions")
                .raw(r#"{"model":"opencode/big-pickle","messages":[{"role":"user","content":"hi"}],"__proto__":{"polluted":true}}"#)
                .header("content-type", "application/json"),
            RequestSpec::post("/v1/chat/completions")
                .raw(r#"{"model":"opencode/big-pickle","messages":[{"role":"user","content":"hi"}],"constructor":{"prototype":{"polluted":true}}}"#)
                .header("content-type", "application/json"),
        ],
    )
}

pub fn chat_sse_heartbeat() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        event(
            "session.step.started",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "big-pickle" }
            }),
        ),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "Hel"
            }),
        ),
        SseAction::delay(Duration::from_millis(1500)),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "lo"
            }),
        ),
        event(
            "session.step.ended",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "finish": "stop",
                "tokens": {
                    "input": 12,
                    "output": 9,
                    "reasoning": 0,
                    "cache": { "read": 0, "write": 0 }
                }
            }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "sessionID": SESSION_ID, "assistantMessageID": "msg_a1" }),
        ),
        SseAction::HoldOpen,
    ];
    actions.push(SseAction::HoldOpen);
    Scenario::new(
        "chat_sse_heartbeat",
        session_script(actions),
        vec![RequestSpec::post("/v1/chat/completions").json(chat_body(true))],
    )
    .env_set("OPENCODE_SSE_HEARTBEAT_MS", "1000")
}

pub fn security_local_files_allowed() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Read this file." },
                { "type": "document", "document": { "path": "{{DATA_DIR}}/workspace/allowed.txt" } }
            ]
        }]
    });
    Scenario::new(
        "security_local_files_allowed",
        simple_turn_script(&["I read the file."]),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_ALLOW_LOCAL_FILES", "true")
    .seed_file("workspace/allowed.txt", "hello local file\n")
}

pub fn security_local_file_outside_root() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Read this file." },
                { "type": "document", "document": { "path": "{{DATA_DIR}}/../outside.txt" } }
            ]
        }]
    });
    Scenario::new(
        "security_local_file_outside_root",
        UpstreamScript::default(),
        vec![RequestSpec::post("/v1/chat/completions").json(body)],
    )
    .env_set("OPENCODE_ALLOW_LOCAL_FILES", "true")
    .seed_file("../outside.txt", "outside the allowed root\n")
}

pub fn operations_gateway_logging() -> Scenario {
    Scenario::new(
        "operations_gateway_logging",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::get("/health").header("accept-version", "2024-01-01"),
            RequestSpec::post("/v1/chat/completions").json(chat_body(false)),
            RequestSpec::post("/v1/chat/completions").json(json!({
                "model": "nope",
                "messages": [{ "role": "user", "content": "hi" }]
            })),
        ],
    )
    .env_set("OPENCODE_LOG_LEVEL", "info")
    .env_set("OPENCODE_LOG_PRETTY", "false")
    .capture_logs()
    .no_files()
}

pub fn operations_dotenv_loading() -> Scenario {
    Scenario::new(
        "operations_dotenv_loading",
        UpstreamScript::default(),
        vec![
            RequestSpec::get("/health").header("origin", "https://dotenv.example"),
            RequestSpec::get("/admin/config"),
        ],
    )
    .env_file(
        "OPENCODE_AGENT=plan\nOPENCODE_CORS_ORIGINS=https://dotenv.example\nOPENCODE_API_KEY=sk-dotenv-should-not-win\n",
    )
}

pub fn operations_admin_cooldown() -> Scenario {
    Scenario::new(
        "operations_admin_cooldown",
        UpstreamScript::default(),
        vec![
            RequestSpec::post("/admin/upstream/restart"),
            RequestSpec::post("/admin/upstream/restart"),
        ],
    )
    .env_set("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "3600000")
    .warmup_ms(150)
}

pub fn session_seeded_foreign_fingerprint() -> Scenario {
    let seeded = json!({
        "version": 1,
        "fingerprint": "foreign-instance",
        "records": {
            "seed-conversation:ses_seed": {
                "key": "seed-conversation",
                "sessionId": "ses_seed",
                "model": CHAT_MODEL,
                "agent": "build",
                "variant": null,
                "permissionProfile": "default",
                "toolsHash": "none",
                "deliveredCount": 1,
                "prefixHash": "0000000000000000000000000000000000000000000000000000000000000000",
                "createdAt": 1,
                "lastUsedAt": 1,
                "busy": false,
                "possibleLeftovers": true,
                "lastMessageIds": [],
                "reusedCount": 0
            }
        }
    });
    Scenario::new(
        "session_seeded_foreign_fingerprint",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/chat/completions")
                .header("x-conversation-id", "seed-conversation")
                .json(chat_body(false)),
            RequestSpec::get("/admin/sessions"),
        ],
    )
    .env_set("OPENCODE_SESSION_PERSIST", "true")
    .seed_file(
        "sessions.json",
        serde_json::to_string(&seeded).expect("seed json"),
    )
    .settle_ms(1500)
}

pub fn session_seeded_expired_eviction() -> Scenario {
    let seeded = json!({
        "version": 1,
        "fingerprint": PARITY_INSTANCE_ID,
        "records": {
            "seed-conversation:ses_seed": {
                "key": "seed-conversation",
                "sessionId": "ses_seed",
                "model": CHAT_MODEL,
                "agent": "build",
                "variant": null,
                "permissionProfile": "default",
                "toolsHash": "none",
                "deliveredCount": 1,
                "prefixHash": "0000000000000000000000000000000000000000000000000000000000000000",
                "createdAt": 1,
                "lastUsedAt": 1,
                "busy": false,
                "possibleLeftovers": true,
                "lastMessageIds": [],
                "reusedCount": 0
            }
        }
    });
    let script = simple_turn_script(&["Hello", " world"]).route(
        ScriptedRoute::exact("DELETE", "/api/session/ses_seed").respond(ScriptedResponse::ok(
            json!({ "data": { "id": "ses_seed" } }),
        )),
    );
    Scenario::new(
        "session_seeded_expired_eviction",
        script,
        vec![
            RequestSpec::post("/v1/chat/completions")
                .header("x-conversation-id", "seed-conversation")
                .json(chat_body(false)),
            RequestSpec::get("/admin/sessions"),
        ],
    )
    .env_set("OPENCODE_SESSION_PERSIST", "true")
    .seed_file(
        "sessions.json",
        serde_json::to_string(&seeded).expect("seed json"),
    )
    .settle_ms(1600)
}

pub fn chat_operator_cancel() -> Scenario {
    let mut actions = vec![
        event("server.connected", json!({})),
        await_prompt(SESSION_ID, 1),
        event(
            "session.step.started",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "big-pickle" }
            }),
        ),
        event(
            "session.text.started",
            json!({ "sessionID": SESSION_ID, "assistantMessageID": "msg_a1", "ordinal": 0 }),
        ),
        event(
            "session.text.delta",
            json!({
                "sessionID": SESSION_ID,
                "assistantMessageID": "msg_a1",
                "ordinal": 0,
                "delta": "Partial"
            }),
        ),
        SseAction::HoldOpen,
    ];
    actions.push(SseAction::Close);
    Scenario::new(
        "chat_operator_cancel",
        session_script(actions),
        vec![
            RequestSpec::post("/v1/chat/completions")
                .json(chat_body(true))
                .request_id("turn-cancel-0001")
                .spawn(),
            RequestSpec::get("/admin/turns").delay_before(Duration::from_millis(250)),
            RequestSpec::delete("/admin/turns/by-request/turn-cancel-0001"),
            RequestSpec::get("/admin/sessions").delay_before(Duration::from_millis(300)),
        ],
    )
    .settle_ms(500)
    .capture_metrics()
}

pub fn responses_response_format_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "input": "Return JSON.",
        "text": {
            "format": {
                "type": "json_schema",
                "name": "greeting",
                "schema": {
                    "type": "object",
                    "properties": { "hello": { "type": "string" } },
                    "required": ["hello"]
                }
            }
        }
    });
    Scenario::new(
        "responses_response_format_buffered",
        simple_turn_script(&["{\"hello\":\"world\"}"]),
        vec![RequestSpec::post("/v1/responses").json(body)],
    )
}

pub fn anthropic_response_format_buffered() -> Scenario {
    let body = json!({
        "model": CHAT_MODEL,
        "max_tokens": 64,
        "messages": [{ "role": "user", "content": "Return JSON." }],
        "output_config": {
            "format": {
                "type": "json_schema",
                "schema": {
                    "type": "object",
                    "properties": { "hello": { "type": "string" } },
                    "required": ["hello"]
                }
            }
        }
    });
    Scenario::new(
        "anthropic_response_format_buffered",
        simple_turn_script(&["{\"hello\":\"world\"}"]),
        vec![RequestSpec::post("/v1/messages").json(body)],
    )
}

pub fn security_idempotency_anthropic() -> Scenario {
    Scenario::new(
        "security_idempotency_anthropic",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::post("/v1/messages")
                .header("idempotency-key", "idem-messages")
                .request_id("parity-request-0201")
                .json(anthropic_body(false)),
            RequestSpec::post("/v1/messages")
                .header("idempotency-key", "idem-messages")
                .request_id("parity-request-0202")
                .json(anthropic_body(false)),
        ],
    )
    .env_set(
        "OPENCODE_IDEMPOTENCY_PATH",
        "{{DATA_DIR}}/idempotency.jsonl",
    )
    .settle_ms(300)
}

pub fn operations_request_id_generation() -> Scenario {
    Scenario::new(
        "operations_request_id_generation",
        simple_turn_script(&["Hello", " world"]),
        vec![
            RequestSpec::get("/health").no_request_id(),
            RequestSpec::post("/v1/chat/completions")
                .json(chat_body(false))
                .no_request_id(),
            RequestSpec::post("/v1/chat/completions")
                .json(json!({
                    "model": "nope",
                    "messages": [{ "role": "user", "content": "hi" }]
                }))
                .request_id("bad id!"),
            RequestSpec::post("/v1/chat/completions")
                .raw("{not json")
                .header("content-type", "application/json")
                .no_request_id(),
            RequestSpec::post("/v1/chat/completions")
                .json(chat_body(false))
                .no_auth()
                .no_request_id(),
        ],
    )
    .env_set("OPENCODE_LOG_LEVEL", "info")
    .env_set("OPENCODE_LOG_PRETTY", "false")
    .capture_logs()
    .no_files()
}

// ---------------------------------------------------------------------------
// Scenario groups (one per parity test target)
// ---------------------------------------------------------------------------

pub fn chat_scenarios() -> Vec<Scenario> {
    vec![
        chat_buffered(),
        chat_streamed(),
        chat_reasoning_streamed(),
        chat_tools_buffered(),
        chat_stop_buffered(),
        chat_response_format_buffered(),
        chat_session_reuse(),
        chat_persist(),
        chat_stateless(),
        chat_stop_streamed(),
        chat_disconnect_stream(),
        chat_malformed_frames(),
        chat_sse_reconnect_grace(),
        chat_sse_grace_expired(),
        chat_fresh_session_second_conversation(),
        chat_session_stale_replay(),
        chat_remote_media_allowed(),
        chat_attachment_count_cap(),
        chat_attachment_bytes_cap(),
        chat_sse_heartbeat(),
        chat_operator_cancel(),
        session_seeded_foreign_fingerprint(),
        session_seeded_expired_eviction(),
    ]
}

pub fn responses_scenarios() -> Vec<Scenario> {
    vec![
        responses_buffered(),
        responses_streamed(),
        responses_input_tokens(),
        responses_tools_buffered(),
        responses_response_format_buffered(),
    ]
}

pub fn anthropic_scenarios() -> Vec<Scenario> {
    vec![
        anthropic_buffered(),
        anthropic_streamed(),
        anthropic_count_tokens(),
        anthropic_tools_buffered(),
        anthropic_stop_buffered(),
        anthropic_thinking_streamed(),
        anthropic_response_format_buffered(),
    ]
}

pub fn operations_scenarios() -> Vec<Scenario> {
    vec![
        operations_root_health(),
        operations_admin_config(),
        operations_admin_config_overrides(),
        operations_drain(),
        operations_models(),
        operations_completions_buffered(),
        operations_completions_streamed(),
        operations_embeddings(),
        operations_metrics(),
        operations_admin_actions(),
        operations_usage_ledger(),
        operations_metrics_disabled(),
        operations_gateway_logging(),
        operations_dotenv_loading(),
        operations_admin_cooldown(),
        operations_request_id_generation(),
    ]
}

pub fn errors_scenarios() -> Vec<Scenario> {
    vec![
        errors_auth(),
        errors_not_found_and_validation(),
        errors_upstream_free_limit(),
        errors_upstream_unavailable(),
        errors_body_limit(),
    ]
}

pub fn security_scenarios() -> Vec<Scenario> {
    vec![
        security_admin_keys(),
        security_cors(),
        security_metrics_token(),
        security_rate_limit(),
        security_key_policy_models(),
        security_media_ssrf(),
        security_local_files_disabled(),
        security_remote_media_disabled(),
        security_idempotency(),
        security_idempotency_stream(),
        security_idempotency_anthropic(),
        security_local_files_allowed(),
        security_local_file_outside_root(),
        security_prototype_poisoning(),
    ]
}
