//! Internal, wire-format-agnostic request and event model.
//!
//! Every public API surface (OpenAI chat, OpenAI legacy completions, OpenAI
//! responses, Anthropic messages) is normalised into these types before it
//! reaches the OpenCode upstream layer. Adapters only translate between their
//! own wire format and this model.
//!
//! Field names mirror `src/types/internal.ts`. Serialised forms use the
//! TypeScript spellings (camelCase fields, the same `kind` discriminators) so
//! fixtures captured from the Node oracle round-trip unchanged.

use std::fmt;

use serde::de::{self, Deserializer};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::errors::ApiError;

/// Which public API surface produced a request. Used to shape the response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum Surface {
    #[default]
    #[serde(rename = "openai.chat")]
    OpenAiChat,
    #[serde(rename = "openai.completions")]
    OpenAiCompletions,
    #[serde(rename = "openai.responses")]
    OpenAiResponses,
    #[serde(rename = "anthropic.messages")]
    AnthropicMessages,
}

impl Surface {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiChat => "openai.chat",
            Self::OpenAiCompletions => "openai.completions",
            Self::OpenAiResponses => "openai.responses",
            Self::AnthropicMessages => "anthropic.messages",
        }
    }
}

impl fmt::Display for Surface {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum MessageRole {
    System,
    Developer,
    #[default]
    User,
    Assistant,
    Tool,
}

/// Broad media category, derived from the MIME type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttachmentKind {
    Image,
    Audio,
    Video,
    Document,
    Text,
    Binary,
}

/// A fully resolved, in-memory attachment ready to be sent upstream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    /// Base64 payload without a `data:` prefix.
    pub data: String,
    /// Normalised MIME type, e.g. `image/png`.
    pub mime: String,
    /// Broad category derived from `mime`.
    pub kind: AttachmentKind,
    /// Original file name, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Where the bytes came from; used for logging and error messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// Size of the decoded payload in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

/// A client-supplied tool declaration (OpenAI `tools` / Anthropic `tools`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema object describing the tool arguments.
    pub parameters: Value,
}

/// A tool invocation emitted by the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// Raw JSON string of the arguments, as required by both wire formats.
    pub arguments: String,
}

/// One normalised conversation turn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct InternalMessage {
    #[serde(default)]
    pub role: MessageRole,
    /// Flattened textual content of the turn.
    #[serde(default)]
    pub text: String,
    /// Attachments carried by this turn (user turns only, in practice).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments: Option<Vec<Attachment>>,
    /// Assistant tool invocations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    /// For `role: "tool"`: the id of the tool call this message answers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// For `role: "tool"`: the tool name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Normalised reasoning request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningRequest {
    /// True when the caller explicitly asked for reasoning output.
    #[serde(default)]
    pub enabled: bool,
    /// Requested effort label, as supplied by the caller (already lower-cased).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Anthropic `thinking.budget_tokens`, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_tokens: Option<u64>,
    /// True when the caller explicitly disabled reasoning (Anthropic `thinking.type=disabled`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<bool>,
}

/// JSON output shape requested by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseFormatType {
    JsonObject,
    JsonSchema,
}

impl ResponseFormatType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::JsonObject => "json_object",
            Self::JsonSchema => "json_schema",
        }
    }
}

/// JSON output shape requested by the caller.
///
/// OpenAI chat sends `response_format`, the Responses surface sends
/// `text.format`. OpenCode cannot receive an output schema, so the gateway
/// renders it into the prompt; it is a best-effort contract with the model,
/// not a server-enforced one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResponseFormat {
    #[serde(rename = "type")]
    pub r#type: ResponseFormatType,
    /// Schema name, when the caller supplied one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// JSON Schema the reply should validate against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
}

/// Which tool the model is allowed to call (or whether it must call one).
///
/// The TypeScript contract is `"auto" | "none" | "required" | { name }`; the
/// custom serialiser below keeps that exact wire shape.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

impl Serialize for ToolChoice {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Auto => serializer.serialize_str("auto"),
            Self::None => serializer.serialize_str("none"),
            Self::Required => serializer.serialize_str("required"),
            Self::Named(name) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("name", name)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ToolChoice {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Value::deserialize(deserializer)? {
            Value::String(choice) => match choice.as_str() {
                "auto" => Ok(Self::Auto),
                "none" => Ok(Self::None),
                "required" => Ok(Self::Required),
                other => Err(de::Error::custom(format!(
                    "unknown tool_choice keyword `{other}`"
                ))),
            },
            Value::Object(map) => match map.get("name") {
                Some(Value::String(name)) => Ok(Self::Named(name.clone())),
                _ => Err(de::Error::custom(
                    "named tool_choice requires a string `name`",
                )),
            },
            _ => Err(de::Error::custom(
                "tool_choice must be auto, none, required, or { name }",
            )),
        }
    }
}

/// A fully normalised completion request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct InternalRequest {
    #[serde(default)]
    pub surface: Surface,
    /// Canonical upstream model reference, e.g. `opencode/deepseek-v4.1-flash-free`.
    pub model: String,
    /// Explicit thinking-effort variant requested through `model#variant`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default)]
    pub messages: Vec<InternalMessage>,
    #[serde(default)]
    pub stream: bool,
    /// Client tools to bridge into the prompt. Empty when the caller sent none.
    #[serde(default)]
    pub tools: Vec<ToolDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<ToolChoice>,
    /// When `false`, the bridged tool instructions ask the model for at most one
    /// tool call per turn. Unset and `true` both mean "as many as it needs".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel_tool_calls: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<ReasoningRequest>,
    /// Requested JSON output shape; rendered into the prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_format: Option<ResponseFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    /// OpenAI `service_tier` (`"auto"` / `"default"` / `"flex"` / …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Vec<String>>,
    /// Explicit conversation key (`x-conversation-id` header).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_key: Option<String>,
    /// OpenCode agent to run the turn with; defaults to the server configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Extra client-side correlation data. Never logged or forwarded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

/// Token accounting normalised across wire formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub reasoning_tokens: u64,
    #[serde(default)]
    pub cache_read_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
}

pub const EMPTY_USAGE: Usage = Usage {
    input_tokens: 0,
    output_tokens: 0,
    reasoning_tokens: 0,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    total_tokens: 0,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    #[default]
    Stop,
    Length,
    ToolCalls,
    ContentFilter,
    Error,
    Cancelled,
}

impl FinishReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Length => "length",
            Self::ToolCalls => "tool_calls",
            Self::ContentFilter => "content_filter",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum NativeToolStatus {
    #[default]
    Started,
    Input,
    Called,
    Succeeded,
    Failed,
}

/// A native OpenCode tool invocation observed in the upstream event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeToolActivity {
    pub id: String,
    pub name: String,
    pub status: NativeToolStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Visible-item arrival order for adapters whose output is order-sensitive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputOrderItem {
    Text,
    Reasoning,
}

/// Normalised stream of completion events.
///
/// Serialised as an internally tagged JSON object with the TypeScript `kind`
/// discriminator (`start`, `text_delta`, `text_end`, …) and camelCase fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum CompletionEvent {
    Start {
        session_id: String,
        message_id: String,
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        variant: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
        reused_session: bool,
        /// True when thinking-effort output will be surfaced.
        reasoning_enabled: bool,
        /// Explanation of the variant/reasoning decision, for diagnostics.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
        /// Model the caller requested when a fallback answered instead.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fallback_from: Option<String>,
        /// Total model attempts made for this turn (primary included).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fallback_attempts: Option<u32>,
    },
    ReasoningDelta {
        text: String,
        ordinal: u32,
    },
    ReasoningEnd {
        text: String,
        ordinal: u32,
        /// Upstream assistant message id, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
    },
    TextDelta {
        text: String,
        ordinal: u32,
    },
    TextEnd {
        text: String,
        ordinal: u32,
        /// Upstream assistant message id, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
    },
    ToolCalls {
        calls: Vec<ToolCall>,
    },
    NativeTool {
        activity: NativeToolActivity,
    },
    Usage {
        usage: Usage,
    },
    End {
        finish_reason: FinishReason,
        usage: Usage,
        message_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_finish: Option<String>,
        /// Provider-reported cost of the turn, when the upstream reported one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
    },
    Error {
        error: ApiError,
        /// Usage accumulated before a failed/cancelled turn ended.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        /// Provider-reported spend accumulated before the failure, when positive.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
    },
}

/// Buffered aggregate returned by `collect_completion`.
///
/// Mirrors `CollectedCompletion` in `src/upstream/completion.ts` field for
/// field; serialised with the TypeScript camelCase names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CollectedCompletion {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub reasoning: String,
    #[serde(default)]
    pub calls: Vec<ToolCall>,
    #[serde(default)]
    pub finish_reason: FinishReason,
    #[serde(default)]
    pub usage: Usage,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub message_id: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default)]
    pub reasoning_enabled: bool,
    #[serde(default)]
    pub reused_session: bool,
    #[serde(default)]
    pub native_tools: Vec<NativeToolActivity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Provider-reported cost of the turn, when the upstream reported one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
    /// Visible-item arrival order for adapters whose output is order-sensitive.
    #[serde(default)]
    pub output_order: Vec<OutputOrderItem>,
    /// Requested model that failed over to the model that actually answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_attempts: Option<u32>,
}
