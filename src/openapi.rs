//! Machine-readable OpenAPI 3.1 contract for the gateway.
//!
//! The document is generated from one Rust-owned description so the committed
//! `docs/openapi.json` can be compared with `opencode-api openapi` in CI.

use serde_json::{json, Value};

use crate::version::{SERVICE_NAME, VERSION};

/// Return the OpenAPI 3.1 document for every public and operational route.
pub fn document() -> Value {
    let error_response = json!({
        "description": "Request failed with the surface-appropriate JSON error envelope.",
        "content": {
            "application/json": {
                "schema": { "$ref": "#/components/schemas/ErrorResponse" }
            }
        }
    });
    let auth_error = json!({ "$ref": "#/components/responses/ErrorResponse" });
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "OpenCode API",
            "version": VERSION,
            "description": "OpenAI- and Anthropic-compatible gateway for the OpenCode CLI runtime.",
            "x-service": SERVICE_NAME
        },
        "servers": [{ "url": "http://127.0.0.1:20123" }],
        "security": [{ "bearerAuth": [] }, { "apiKeyAuth": [] }],
        "paths": {
            "/": {
                "get": {
                    "summary": "Endpoint index",
                    "security": [],
                    "responses": { "200": { "description": "Gateway endpoint list" } }
                }
            },
            "/health": {
                "get": {
                    "summary": "Liveness and upstream readiness snapshot",
                    "security": [],
                    "responses": { "200": { "description": "Gateway is alive" } }
                }
            },
            "/healthz": {
                "get": {
                    "summary": "Minimal liveness alias",
                    "security": [],
                    "responses": { "200": { "description": "Gateway is alive" } }
                }
            },
            "/ready": {
                "get": {
                    "summary": "Cached readiness probe",
                    "security": [],
                    "responses": {
                        "200": { "description": "Ready" },
                        "503": { "description": "Draining, cold catalogue, upstream unavailable, or event stream disconnected" }
                    }
                }
            },
            "/metrics": {
                "get": {
                    "summary": "Prometheus exposition",
                    "responses": {
                        "200": { "description": "Prometheus text format" },
                        "401": auth_error,
                        "404": { "description": "Metrics disabled" }
                    }
                }
            },
            "/v1/models": {
                "get": {
                    "summary": "List visible models",
                    "parameters": [{ "name": "refresh", "in": "query", "schema": { "type": "string" } }],
                    "responses": { "200": { "description": "OpenAI model list" }, "401": auth_error }
                }
            },
            "/v1/models/{id}": {
                "get": {
                    "summary": "Get one model by bare id, alias, or provider/model",
                    "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
                    "responses": { "200": { "description": "Model object" }, "401": auth_error, "404": error_response }
                }
            },
            "/v1/chat/completions": {
                "post": {
                    "summary": "OpenAI Chat Completions",
                    "parameters": [{ "$ref": "#/components/parameters/IdempotencyKey" }],
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ChatRequest" } } } },
                    "responses": { "200": { "description": "Buffered completion or SSE stream" }, "400": error_response, "401": auth_error, "429": error_response }
                }
            },
            "/v1/responses": {
                "post": {
                    "summary": "OpenAI Responses",
                    "parameters": [{ "$ref": "#/components/parameters/IdempotencyKey" }],
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ResponsesRequest" } } } },
                    "responses": { "200": { "description": "Buffered response or typed SSE events" }, "400": error_response, "401": auth_error }
                }
            },
            "/v1/responses/input_tokens": {
                "post": {
                    "summary": "Estimate Responses input tokens without running a turn",
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ResponsesRequest" } } } },
                    "responses": { "200": { "description": "Token estimate" }, "400": error_response, "401": auth_error }
                }
            },
            "/v1/completions": {
                "post": {
                    "summary": "Legacy OpenAI text completions",
                    "parameters": [{ "$ref": "#/components/parameters/IdempotencyKey" }],
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CompletionRequest" } } } },
                    "responses": { "200": { "description": "Buffered completion or SSE stream" }, "400": error_response, "401": auth_error }
                }
            },
            "/v1/messages": {
                "post": {
                    "summary": "Anthropic Messages",
                    "parameters": [{ "$ref": "#/components/parameters/IdempotencyKey" }],
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/AnthropicMessagesRequest" } } } },
                    "responses": { "200": { "description": "Buffered message or Anthropic SSE stream" }, "400": error_response, "401": auth_error }
                }
            },
            "/v1/messages/count_tokens": {
                "post": {
                    "summary": "Estimate Anthropic Messages input tokens",
                    "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/AnthropicMessagesRequest" } } } },
                    "responses": { "200": { "description": "Token estimate" }, "400": error_response, "401": auth_error }
                }
            },
            "/v1/embeddings": {
                "post": {
                    "summary": "Embeddings (always 501; OpenCode exposes no embedding model)",
                    "responses": { "501": error_response, "401": auth_error }
                }
            },
            "/admin/status": admin_get("Configuration, upstream, catalog, and session snapshot"),
            "/admin/config": admin_get("Effective configuration with secrets redacted"),
            "/admin/models": admin_get("Model health and cached catalogue"),
            "/admin/events": admin_get("Event-stream diagnostics"),
            "/admin/models/refresh": admin_post("Force a model catalogue reload"),
            "/admin/models/health/reset": admin_post("Reset all model circuit-breaker cooldowns"),
            "/admin/sessions": {
                "get": admin_operation("List sticky sessions"),
                "delete": admin_operation("Drop every sticky session")
            },
            "/admin/sessions/{key}": {
                "delete": admin_operation_with_param("Drop one sticky session by key", "key")
            },
            "/admin/upstream/restart": admin_post("Restart or re-resolve the upstream server"),
            "/admin/events/reconnect": admin_post("Restart the upstream event-stream subscription"),
            "/admin/drain": admin_post("Enter drain mode"),
            "/admin/resume": admin_post("Leave drain mode"),
            "/admin/usage": {
                "get": admin_operation("Read process-lifetime or windowed usage and cost"),
                "delete": admin_operation("Reset the usage ledger")
            },
            "/admin/usage/{key}": {
                "delete": admin_operation_with_param("Reset one caller's budget accounting", "key")
            },
            "/admin/turns": {
                "get": admin_operation("List in-flight turns"),
                "delete": admin_operation("Cancel every in-flight turn")
            },
            "/admin/turns/by-request/{requestId}": {
                "delete": admin_operation_with_param("Cancel turns by caller request id", "requestId")
            },
            "/admin/turns/{turnId}": {
                "delete": admin_operation_with_param("Cancel one in-flight turn", "turnId")
            }
        },
        "components": {
            "securitySchemes": {
                "bearerAuth": { "type": "http", "scheme": "bearer" },
                "apiKeyAuth": { "type": "apiKey", "in": "header", "name": "x-api-key" }
            },
            "parameters": {
                "IdempotencyKey": {
                    "name": "Idempotency-Key",
                    "in": "header",
                    "required": false,
                    "schema": { "type": "string", "pattern": "^[A-Za-z0-9._:-]{1,128}$" }
                }
            },
            "responses": {
                "ErrorResponse": {
                    "description": "Error response",
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                }
            },
            "schemas": {
                "ErrorResponse": {
                    "type": "object",
                    "required": ["error"],
                    "properties": {
                        "error": {
                            "type": "object",
                            "required": ["message", "type"],
                            "properties": {
                                "message": { "type": "string" },
                                "type": { "type": "string" },
                                "code": { "type": ["string", "null"] },
                                "param": { "type": ["string", "null"] }
                            }
                        }
                    }
                },
                "Message": {
                    "type": "object",
                    "required": ["role", "content"],
                    "properties": {
                        "role": { "type": "string" },
                        "content": {},
                        "name": { "type": "string" },
                        "tool_calls": { "type": "array", "items": { "type": "object" } },
                        "tool_call_id": { "type": "string" }
                    }
                },
                "ChatRequest": {
                    "type": "object",
                    "required": ["model", "messages"],
                    "properties": {
                        "model": { "type": "string" },
                        "messages": { "type": "array", "items": { "$ref": "#/components/schemas/Message" } },
                        "stream": { "type": "boolean" },
                        "tools": { "type": "array", "items": { "type": "object" } },
                        "tool_choice": {},
                        "reasoning_effort": { "type": "string" },
                        "max_tokens": { "type": "integer" },
                        "temperature": { "type": "number" },
                        "stop": {}
                    },
                    "additionalProperties": true
                },
                "ResponsesRequest": {
                    "type": "object",
                    "required": ["model", "input"],
                    "properties": {
                        "model": { "type": "string" },
                        "input": {},
                        "instructions": { "type": "string" },
                        "stream": { "type": "boolean" },
                        "tools": { "type": "array", "items": { "type": "object" } },
                        "reasoning": { "type": "object" },
                        "text": { "type": "object" },
                        "truncation": { "type": "string", "enum": ["disabled", "auto"] }
                    },
                    "additionalProperties": true
                },
                "CompletionRequest": {
                    "type": "object",
                    "required": ["model", "prompt"],
                    "properties": {
                        "model": { "type": "string" },
                        "prompt": {},
                        "stream": { "type": "boolean" },
                        "max_tokens": { "type": "integer" }
                    },
                    "additionalProperties": true
                },
                "AnthropicMessagesRequest": {
                    "type": "object",
                    "required": ["model", "messages", "max_tokens"],
                    "properties": {
                        "model": { "type": "string" },
                        "messages": { "type": "array", "items": { "type": "object" } },
                        "max_tokens": { "type": "integer" },
                        "system": {},
                        "stream": { "type": "boolean" },
                        "tools": { "type": "array", "items": { "type": "object" } },
                        "thinking": { "type": "object" }
                    },
                    "additionalProperties": true
                }
            }
        }
    })
}

fn admin_operation(summary: &str) -> Value {
    json!({
        "summary": summary,
        "responses": {
            "200": { "description": "Operation result" },
            "400": {
                "description": "Invalid request",
                "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
            },
            "401": {
                "description": "Missing or invalid admin API key",
                "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
            },
            "403": {
                "description": "Admin credential lacks the required capability",
                "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
            },
            "429": {
                "description": "Cooldown, operation in progress, or rate limit",
                "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
            }
        }
    })
}

fn admin_get(summary: &str) -> Value {
    json!({ "get": admin_operation(summary) })
}

fn admin_post(summary: &str) -> Value {
    json!({ "post": admin_operation(summary) })
}

fn admin_operation_with_param(summary: &str, param: &str) -> Value {
    let mut operation = admin_operation(summary);
    if let Some(object) = operation.as_object_mut() {
        object.insert(
            "parameters".to_string(),
            json!([{
                "name": param,
                "in": "path",
                "required": true,
                "schema": { "type": "string" }
            }]),
        );
    }
    operation
}

/// Pretty-printed document used by the CLI and committed documentation.
pub fn document_pretty() -> String {
    let mut text = serde_json::to_string_pretty(&document()).expect("OpenAPI document serializes");
    text.push('\n');
    text
}
