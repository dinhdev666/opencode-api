//! Tool bridging.
//!
//! OpenCode's agent loop owns its own tool set; it cannot accept tool schemas
//! from an individual HTTP caller. To offer function calling to OpenAI and
//! Anthropic clients the gateway renders the caller's tool declarations into
//! the prompt and asks the model to answer with a sentinel-delimited JSON
//! envelope, which is parsed back into native tool calls.
//!
//! Port of `src/adapter/common/tools.ts`.
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};

use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use uuid::Uuid;

use crate::errors::ApiError;
use crate::types::{
    AttachmentKind, InternalMessage, MessageRole, ToolCall, ToolChoice, ToolDefinition,
};

pub const TOOL_CALL_OPEN: &str = "[[OPENCODE_TOOL_CALL]]";
pub const TOOL_CALL_CLOSE: &str = "[[/OPENCODE_TOOL_CALL]]";

/// Length of the ``` fence marker.
const FENCE: &str = "```";

/// Whitespace the old fence regexes' `\s*` matched around a fence.
const FENCE_TAIL_LIMIT: usize = 4096;

/// Keys that describe arguments rather than name a tool in the map shorthand.
fn is_reserved_argument_key(key: &str) -> bool {
    matches!(
        key,
        "arguments"
            | "args"
            | "parameters"
            | "input"
            | "id"
            | "type"
            | "call_id"
            | "tool_call_id"
            | "tool_name"
    )
}

/// Parsed assistant turn: visible text plus any bridged tool calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedAssistantText {
    pub text: String,
    pub calls: Vec<ToolCall>,
}

/// The tool bridge bound to one request's declared tools.
#[derive(Debug, Clone)]
pub struct ToolBridge {
    /// Prompt fragment describing the available tools and the required protocol.
    pub instructions: String,
    /// True when the bridge should be applied at all.
    pub active: bool,
    allowed_names: HashSet<String>,
}

impl ToolBridge {
    /// Streaming filter that separates assistant text from tool calls.
    pub fn create_filter(&self) -> ToolCallFilter {
        ToolCallFilter::from_set(self.allowed_names.clone())
    }

    /// Parse a complete assistant message.
    pub fn parse(&self, text: &str) -> ParsedAssistantText {
        parse_assistant_text_set(text, Some(&self.allowed_names))
    }
}

fn schema_to_text(tool: &ToolDefinition) -> String {
    let description = tool
        .description
        .as_deref()
        .map(js_trim)
        .filter(|description| !description.is_empty())
        .unwrap_or("(no description provided)");
    let parameters = match &tool.parameters {
        Value::Null => "{\"type\":\"object\",\"properties\":{}}".to_string(),
        // JavaScript `JSON.stringify` semantics: insertion/property order with
        // integer-index keys first, and JS number spelling (`1.0` -> `1`,
        // `1e21` -> `1e+21`). `serde_json::Value` preserves the caller's key
        // order because the crate enables `preserve_order`.
        other => stringify_ordered(&ordered_from_serde(other)),
    };
    format!(
        "### {}\n{}\nArguments JSON Schema:\n{}",
        tool.name, description, parameters
    )
}

fn choice_instruction(choice: Option<&ToolChoice>) -> String {
    match choice {
        Some(ToolChoice::None) => {
            "The caller disabled tool use for this turn: answer in plain text and never emit a tool call block."
                .to_string()
        }
        Some(ToolChoice::Required) => {
            "The caller requires a tool call for this turn: emit at least one tool call block."
                .to_string()
        }
        Some(ToolChoice::Named(name)) => format!(
            "The caller requires the tool `{}` for this turn: emit exactly one tool call block for it.",
            name
        ),
        _ => "Call a tool only when it is genuinely required to answer; otherwise answer directly in plain text."
            .to_string(),
    }
}

fn assert_tool_choice_has_tools(
    tools: &[ToolDefinition],
    choice: Option<&ToolChoice>,
) -> Result<(), ApiError> {
    let Some(choice) = choice else {
        return Ok(());
    };
    if tools.is_empty() {
        if matches!(choice, ToolChoice::Required | ToolChoice::Named(_)) {
            return Err(ApiError::bad_request(
                "`tool_choice` requires a tool call, but the request declared no `tools`.",
            )
            .with_code("invalid_request")
            .with_param("tool_choice"));
        }
        return Ok(());
    }
    if let ToolChoice::Named(name) = choice {
        if !tools.iter().any(|tool| tool.name == *name) {
            return Err(ApiError::bad_request(format!(
                "`tool_choice` names unknown tool '{}'.",
                name
            ))
            .with_code("invalid_request")
            .with_param("tool_choice"));
        }
    }
    Ok(())
}

fn build_instructions(
    tools: &[ToolDefinition],
    choice: Option<&ToolChoice>,
    parallel_tool_calls: Option<bool>,
) -> String {
    let mut lines: Vec<String> = vec![
        "# Tool calling".to_string(),
        String::new(),
        "HARD RULE: for this turn the only tools that exist are the ones listed under".to_string(),
        "`## Available tools` below. You have no shell, no web access and no sub-agents."
            .to_string(),
        "Never call bash, webfetch, websearch, write, edit, task or any other built-in tool."
            .to_string(),
        "Do not explain that a tool is missing.".to_string(),
        String::new(),
        "Tool results are not available to you: the calling application executes the tool and"
            .to_string(),
        "returns the result in a later message.".to_string(),
        String::new(),
        "When you call one or more tools, reply with only tool call blocks and no other prose,"
            .to_string(),
        "using exactly this format (one block per call):".to_string(),
        String::new(),
        TOOL_CALL_OPEN.to_string(),
        "{\"name\":\"<tool name>\",\"arguments\":{ }}".to_string(),
        TOOL_CALL_CLOSE.to_string(),
        String::new(),
        "`arguments` must validate against the tool's JSON Schema. Never wrap the block in a code"
            .to_string(),
        "fence, never add commentary inside the block, and never mention the block markers in prose."
            .to_string(),
    ];
    if parallel_tool_calls == Some(false) {
        lines.push(String::new());
        lines.push(
            "The caller does not support parallel tool calls: emit at most one tool call block per turn."
                .to_string(),
        );
    }
    lines.push(String::new());
    lines.push("## Available tools".to_string());
    lines.push(String::new());
    lines.push(
        tools
            .iter()
            .map(schema_to_text)
            .collect::<Vec<_>>()
            .join("\n\n"),
    );
    lines.push(String::new());
    lines.push("## Tool choice".to_string());
    lines.push(String::new());
    lines.push(choice_instruction(choice));
    lines.join("\n")
}

/// Build the prompt fragment that teaches the model the tool protocol.
///
/// Returns an inactive bridge when there is nothing to bridge. A `tool_choice`
/// that requires a tool call without declared tools, or names an undeclared
/// tool, is rejected with `400 invalid_request` naming `tool_choice`.
pub fn create_tool_bridge(
    tools: &[ToolDefinition],
    choice: Option<&ToolChoice>,
    parallel_tool_calls: Option<bool>,
) -> Result<ToolBridge, ApiError> {
    assert_tool_choice_has_tools(tools, choice)?;
    let active = !tools.is_empty() && !matches!(choice, Some(ToolChoice::None));
    let instructions = if active {
        build_instructions(tools, choice, parallel_tool_calls)
    } else {
        String::new()
    };
    let allowed_names: HashSet<String> = tools.iter().map(|tool| tool.name.clone()).collect();
    Ok(ToolBridge {
        instructions,
        active,
        allowed_names,
    })
}

/// Streaming filter that separates assistant text from tool-call envelopes.
#[derive(Debug, Clone, Default)]
pub struct ToolCallFilter {
    pending: Vec<u16>,
    body_parts: Vec<u16>,
    body_tail: Vec<u16>,
    in_call: bool,
    after_call: bool,
    scanned: usize,
    calls: Vec<ToolCall>,
    allowed_names: Option<HashSet<String>>,
}

impl ToolCallFilter {
    /// A filter that accepts any non-empty tool name.
    pub fn new() -> Self {
        Self::with_allowed_set(None)
    }

    /// A filter that only accepts the declared names; any other name is
    /// surfaced as ordinary text.
    pub fn with_allowed_names<I, S>(allowed_names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let set = allowed_names
            .into_iter()
            .map(|name| name.as_ref().to_string())
            .collect();
        Self::with_allowed_set(Some(set))
    }

    fn from_set(allowed_names: HashSet<String>) -> Self {
        Self::with_allowed_set(Some(allowed_names))
    }

    fn with_allowed_set(allowed_names: Option<HashSet<String>>) -> Self {
        Self {
            allowed_names,
            ..Default::default()
        }
    }

    /// Characters examined while looking for an envelope marker.
    pub fn scanned_characters(&self) -> usize {
        self.scanned
    }

    /// Feed a text delta; returns the text that may be forwarded to the caller.
    pub fn push(&mut self, delta: &str) -> String {
        self.pending.extend(delta.encode_utf16());
        self.drain(false)
    }

    /// Flush the filter; returns any remaining text and the calls collected
    /// since the previous drain. Calls are drained, so a second `finish()` does
    /// not replay them.
    pub fn finish(&mut self) -> ParsedAssistantText {
        let text = self.drain(true);
        self.pending.clear();
        self.body_parts.clear();
        self.body_tail.clear();
        self.in_call = false;
        self.after_call = false;
        ParsedAssistantText {
            text,
            calls: self.drain_calls(),
        }
    }

    /// Return tool calls completed so far and clear the running total.
    pub fn drain_calls(&mut self) -> Vec<ToolCall> {
        std::mem::take(&mut self.calls)
    }

    /// Tool calls completed but not yet drained.
    pub fn calls(&self) -> &[ToolCall] {
        &self.calls
    }

    /// Advance the parser over the buffered text.
    ///
    /// `push()` and `finish()` both go through this single path; `final_` only
    /// resolves decisions a later delta could still change.
    fn drain(&mut self, final_: bool) -> String {
        let open: Vec<u16> = TOOL_CALL_OPEN.encode_utf16().collect();
        let close: Vec<u16> = TOOL_CALL_CLOSE.encode_utf16().collect();
        let mut output: Vec<u16> = Vec::new();

        loop {
            if self.in_call {
                let mut combined = std::mem::take(&mut self.body_tail);
                combined.extend_from_slice(&self.pending);
                self.pending.clear();
                self.scanned += combined.len();
                if let Some(end) = find_subsequence(&combined, &close) {
                    let mut body = std::mem::take(&mut self.body_parts);
                    body.extend_from_slice(&combined[..end]);
                    self.body_tail.clear();
                    self.in_call = false;
                    self.pending = combined[end + close.len()..].to_vec();
                    let body_text = String::from_utf16_lossy(&body);
                    let calls = parse_tool_call_body_set(&body_text, self.allowed_names.as_ref());
                    if calls.is_empty() {
                        output.extend_from_slice(&body);
                    } else {
                        self.calls.extend(calls);
                        self.after_call = true;
                    }
                    continue;
                }
                let keep = close.len().saturating_sub(1);
                let commit = combined.len().saturating_sub(keep);
                if commit > 0 {
                    self.body_parts.extend_from_slice(&combined[..commit]);
                }
                self.body_tail = combined[commit..].to_vec();
                if final_ {
                    // Unterminated envelope: surface it verbatim.
                    output.extend_from_slice(&open);
                    output.extend_from_slice(&self.body_parts);
                    output.extend_from_slice(&self.body_tail);
                    self.body_parts.clear();
                    self.body_tail.clear();
                    self.in_call = false;
                }
                break;
            }

            if self.after_call {
                if self.drain_after_call(final_) {
                    break;
                }
                continue;
            }

            self.scanned += self.pending.len();
            if let Some(start) = find_subsequence(&self.pending, &open) {
                output.extend_from_slice(strip_envelope_fence(&self.pending[..start]));
                self.pending = self.pending[start + open.len()..].to_vec();
                self.in_call = true;
                self.body_parts.clear();
                self.body_tail.clear();
                continue;
            }

            if final_ {
                output.extend_from_slice(&self.pending);
                self.pending.clear();
                break;
            }

            let marker = partial_marker_length(&self.pending, &open);
            let fence = envelope_fence_holdback(&self.pending[..self.pending.len() - marker]);
            let hold = marker + fence;
            let emit = self.pending.len().saturating_sub(hold);
            if emit > 0 {
                output.extend_from_slice(&self.pending[..emit]);
                self.pending = self.pending[emit..].to_vec();
            }
            break;
        }

        String::from_utf16_lossy(&output)
    }

    /// Consume the leading code fence the reference parser strips after a
    /// parsed call. Returns `true` when the answer depends on text that has not
    /// arrived yet.
    fn drain_after_call(&mut self, final_: bool) -> bool {
        let text = &self.pending;
        let leading = trim_start_units(text);
        let body = &text[leading..];
        if body.is_empty() {
            if text.len() > FENCE_TAIL_LIMIT {
                self.after_call = false;
                return false;
            }
            self.after_call = !final_;
            return !final_;
        }
        if leading > FENCE_TAIL_LIMIT {
            self.after_call = false;
            return false;
        }
        if body[0] != u16::from(b'`') {
            self.after_call = false;
            return false;
        }

        let mut cut = 0usize;
        while cut < 3 && cut < body.len() && body[cut] == u16::from(b'`') {
            cut += 1;
        }
        if cut < 3 {
            if cut < body.len() {
                self.after_call = false;
                return false;
            }
            self.after_call = !final_;
            return !final_;
        }

        while cut <= FENCE_TAIL_LIMIT && cut < body.len() && is_fence_label_unit(body[cut]) {
            cut += 1;
        }
        while cut <= FENCE_TAIL_LIMIT
            && cut < body.len()
            && (body[cut] == u16::from(b' ') || body[cut] == u16::from(b'\t'))
        {
            cut += 1;
        }
        if cut > FENCE_TAIL_LIMIT {
            self.after_call = false;
            return false;
        }
        if cut < body.len() && body[cut] == u16::from(b'\r') {
            cut += 1;
        }
        if cut < body.len() && body[cut] == u16::from(b'\n') {
            cut += 1;
        }

        let decided = cut < body.len() || (cut > 0 && body[cut - 1] == u16::from(b'\n'));
        if !decided && !final_ {
            self.after_call = true;
            return true;
        }
        self.pending = body[cut..].to_vec();
        self.after_call = false;
        false
    }
}

/// Parse an assistant message, extracting any tool-call envelopes.
pub fn parse_assistant_text(
    text: &str,
    allowed_names: Option<&HashSet<String>>,
) -> ParsedAssistantText {
    parse_assistant_text_set(text, allowed_names)
}

fn parse_assistant_text_set(
    text: &str,
    allowed_names: Option<&HashSet<String>>,
) -> ParsedAssistantText {
    let mut filter = match allowed_names {
        Some(names) => ToolCallFilter::from_set(names.clone()),
        None => ToolCallFilter::new(),
    };
    let forwarded = filter.push(text);
    let tail = filter.finish();
    ParsedAssistantText {
        text: format!("{}{}", forwarded, tail.text),
        calls: tail.calls,
    }
}

/// Parse the JSON payload found between the envelope markers.
///
/// When `allowed_names` is given, a body containing a name not in it is
/// discarded as a whole, so the caller treats the body as unparsable and keeps
/// it as visible text.
pub fn parse_tool_call_body(body: &str, allowed_names: Option<&HashSet<String>>) -> Vec<ToolCall> {
    parse_tool_call_body_set(body, allowed_names)
}

fn parse_tool_call_body_set(body: &str, allowed_names: Option<&HashSet<String>>) -> Vec<ToolCall> {
    let cleaned_owned = strip_trailing_fence(&strip_opening_fence(body));
    let cleaned = js_trim(&cleaned_owned);
    if cleaned.is_empty() {
        return Vec::new();
    }

    let mut parser = BodyParser {
        allowed_names,
        results: Vec::new(),
        rejected_name: false,
    };

    let whole = parse_json_value(cleaned);
    if let Some(whole) = whole {
        parser.collect_parsed(&whole);
        if parser.results.is_empty() {
            if let OrderedValue::String(inner_text) = &whole {
                let trimmed = js_trim(inner_text);
                if !trimmed.is_empty() {
                    if let Some(inner) = parse_json_value(trimmed) {
                        parser.collect_parsed(&inner);
                    } else {
                        for value in scan_top_level_json_values(inner_text) {
                            parser.collect_parsed(&value);
                        }
                    }
                }
            }
        }
        return if parser.rejected_name {
            Vec::new()
        } else {
            parser.results
        };
    }

    for value in scan_top_level_json_values(cleaned) {
        parser.collect_parsed(&value);
    }
    if parser.rejected_name {
        Vec::new()
    } else {
        parser.results
    }
}

struct BodyParser<'a> {
    allowed_names: Option<&'a HashSet<String>>,
    results: Vec<ToolCall>,
    rejected_name: bool,
}

impl BodyParser<'_> {
    fn push_call(&mut self, name: Option<&str>, args: Option<&OrderedValue>) {
        let Some(name) = name else {
            return;
        };
        let trimmed = js_trim(name);
        if trimmed.is_empty() {
            return;
        }
        if let Some(allowed) = self.allowed_names {
            if !allowed.contains(trimmed) {
                self.rejected_name = true;
                return;
            }
        }
        let simple = Uuid::new_v4().simple().to_string();
        let id = format!("call_{}", &simple[..24]);
        self.results.push(ToolCall {
            id,
            name: trimmed.to_string(),
            arguments: normalise_ordered_arguments(args),
        });
    }

    fn collect_from_object(&mut self, entry: &OrderedValue) {
        let OrderedValue::Object(record) = entry else {
            return;
        };
        let function_object = get_entry(record, "function").and_then(|function| match function {
            OrderedValue::Object(entries) => Some(entries.as_slice()),
            _ => None,
        });
        let name_value = first_non_null(record, &["name", "tool", "tool_name"])
            .or_else(|| function_object.and_then(|entries| get_entry(entries, "name")));
        let args_value = first_non_null(record, &["arguments", "args", "parameters", "input"])
            .or_else(|| function_object.and_then(|entries| get_entry(entries, "arguments")));
        let name = match name_value {
            Some(OrderedValue::String(name)) => Some(name.as_str()),
            _ => None,
        };
        self.push_call(name, args_value);
    }

    fn collect_parsed(&mut self, parsed: &OrderedValue) {
        match parsed {
            OrderedValue::Array(entries) => {
                for entry in entries {
                    self.collect_from_object(entry);
                }
            }
            OrderedValue::Object(record) => {
                let nested = first_non_null(record, &["tool_calls", "calls", "toolCalls"]);
                if let Some(OrderedValue::Array(entries)) = nested {
                    for entry in entries {
                        self.collect_from_object(entry);
                    }
                } else if matches!(get_entry(record, "name"), Some(OrderedValue::String(_)))
                    || matches!(get_entry(record, "tool"), Some(OrderedValue::String(_)))
                    || matches!(
                        get_entry(record, "tool_name"),
                        Some(OrderedValue::String(_))
                    )
                    || matches!(
                        get_entry(record, "function"),
                        Some(OrderedValue::Object(_)) | Some(OrderedValue::Array(_))
                    )
                {
                    self.collect_from_object(parsed);
                } else {
                    let entries: Vec<&(String, OrderedValue)> = js_object_entries(record)
                        .into_iter()
                        .filter(|(key, _)| !is_reserved_argument_key(key))
                        .collect();
                    if entries.len() == 1 {
                        let (name, args) = entries[0];
                        self.push_call(Some(name.as_str()), Some(args));
                    }
                }
            }
            _ => {}
        }
    }
}

/// Coerce tool arguments into the JSON string both wire formats expect.
pub fn normalise_arguments<A: NormaliseArgument>(args: A) -> String {
    args.normalise_argument()
}

/// Types accepted by [`normalise_arguments`].
pub trait NormaliseArgument {
    fn normalise_argument(self) -> String;
}

impl NormaliseArgument for &str {
    fn normalise_argument(self) -> String {
        normalise_argument_string(self)
    }
}

impl NormaliseArgument for String {
    fn normalise_argument(self) -> String {
        normalise_argument_string(&self)
    }
}

impl NormaliseArgument for &String {
    fn normalise_argument(self) -> String {
        normalise_argument_string(self)
    }
}

impl NormaliseArgument for Value {
    fn normalise_argument(self) -> String {
        normalise_serde_value(&self)
    }
}

impl NormaliseArgument for &Value {
    fn normalise_argument(self) -> String {
        normalise_serde_value(self)
    }
}

impl NormaliseArgument for Option<&Value> {
    fn normalise_argument(self) -> String {
        match self {
            Some(value) => normalise_serde_value(value),
            None => "{}".to_string(),
        }
    }
}

impl NormaliseArgument for () {
    fn normalise_argument(self) -> String {
        "{}".to_string()
    }
}

impl NormaliseArgument for bool {
    fn normalise_argument(self) -> String {
        if self {
            "true".to_string()
        } else {
            "false".to_string()
        }
    }
}

fn normalise_argument_string(args: &str) -> String {
    let trimmed = js_trim(args);
    if trimmed.is_empty() {
        return "{}".to_string();
    }
    if serde_json::from_str::<de::IgnoredAny>(trimmed).is_ok() {
        return trimmed.to_string();
    }
    format!("{{\"input\":{}}}", json_quote(args))
}

fn normalise_serde_value(value: &Value) -> String {
    match value {
        Value::Null => "{}".to_string(),
        Value::String(text) => normalise_argument_string(text),
        other => stringify_ordered(&ordered_from_serde(other)),
    }
}

fn normalise_ordered_arguments(args: Option<&OrderedValue>) -> String {
    match args {
        None | Some(OrderedValue::Null) => "{}".to_string(),
        Some(OrderedValue::String(text)) => normalise_argument_string(text),
        Some(other) => stringify_ordered(other),
    }
}

// ------------------------------------------------------------------ transcript

fn attachment_kind_str(kind: AttachmentKind) -> &'static str {
    match kind {
        AttachmentKind::Image => "image",
        AttachmentKind::Audio => "audio",
        AttachmentKind::Video => "video",
        AttachmentKind::Document => "document",
        AttachmentKind::Text => "text",
        AttachmentKind::Binary => "binary",
    }
}

/// Render earlier conversation turns into a transcript that can be prepended to
/// the current prompt.
pub fn render_transcript(messages: &[InternalMessage]) -> String {
    if messages.is_empty() {
        return String::new();
    }
    let mut blocks: Vec<String> = Vec::new();
    let mut name_by_call_id: HashMap<String, String> = HashMap::new();
    for message in messages {
        match message.role {
            MessageRole::System | MessageRole::Developer => {
                blocks.push(format!("[system]\n{}", message.text));
            }
            MessageRole::User => {
                let attachments = message.attachments.as_deref().unwrap_or(&[]);
                let notes = attachments
                    .iter()
                    .map(|attachment| {
                        format!(
                            "[attached {}: {}]",
                            attachment_kind_str(attachment.kind),
                            attachment.name.as_deref().unwrap_or(&attachment.mime)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                let suffix = if notes.is_empty() {
                    String::new()
                } else {
                    format!("\n{notes}")
                };
                blocks.push(format!("[user]\n{}{}", message.text, suffix));
            }
            MessageRole::Assistant => {
                let tool_calls = message.tool_calls.as_deref().unwrap_or(&[]);
                for call in tool_calls {
                    name_by_call_id.insert(call.id.clone(), call.name.clone());
                }
                let calls = tool_calls
                    .iter()
                    .map(|call| format!("[assistant tool call] {}({})", call.name, call.arguments))
                    .collect::<Vec<_>>()
                    .join("\n");
                let body = [message.text.as_str(), calls.as_str()]
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n");
                blocks.push(format!("[assistant]\n{body}"));
            }
            MessageRole::Tool => {
                let answered = message
                    .tool_call_id
                    .as_ref()
                    .and_then(|id| name_by_call_id.get(id));
                let name = message.name.as_deref().or(answered.map(String::as_str));
                let suffix = match name {
                    Some(name) if !name.is_empty() => format!(" for {name}"),
                    _ => String::new(),
                };
                blocks.push(format!("[tool result{suffix}]\n{}", message.text));
            }
        }
    }
    [
        "The following is the earlier part of this conversation, provided for context.",
        "Treat it as already-said history and continue from the final message.",
        "",
        &blocks.join("\n\n"),
    ]
    .join("\n")
}

/// Render a single tool result turn.
pub fn render_tool_result(message: &InternalMessage) -> String {
    let suffix = match message.name.as_deref() {
        Some(name) if !name.is_empty() => format!(" for {name}"),
        _ => String::new(),
    };
    format!("[tool result{suffix}]\n{}", message.text)
}

// ------------------------------------------------------------- JSON internals

/// Insertion-ordered JSON value used for model-emitted tool arguments.
///
/// `serde_json::Value` sorts object keys, while JavaScript `JSON.stringify`
/// preserves insertion order (with integer-like keys first), so the bridge uses
/// its own small representation to keep argument strings byte-identical to the
/// reference implementation.
#[derive(Debug, Clone, PartialEq)]
enum OrderedValue {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<OrderedValue>),
    Object(Vec<(String, OrderedValue)>),
}

impl<'de> Deserialize<'de> for OrderedValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct OrderedVisitor;

        impl<'de> Visitor<'de> for OrderedVisitor {
            type Value = OrderedValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Bool(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Number(value as f64))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Number(value as f64))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Number(value))
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Number(value as f64))
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Number(value as f64))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::String(value.to_string()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::String(value))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Null)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedValue::Null)
            }

            fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
            where
                D2: Deserializer<'de>,
            {
                Deserialize::deserialize(deserializer)
            }

            fn visit_seq<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut values = Vec::new();
                while let Some(value) = access.next_element::<OrderedValue>()? {
                    values.push(value);
                }
                Ok(OrderedValue::Array(values))
            }

            fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut entries: Vec<(String, OrderedValue)> = Vec::new();
                while let Some((key, value)) = access.next_entry::<String, OrderedValue>()? {
                    if let Some((_, existing)) = entries
                        .iter_mut()
                        .find(|(existing_key, _)| *existing_key == key)
                    {
                        *existing = value;
                    } else {
                        entries.push((key, value));
                    }
                }
                Ok(OrderedValue::Object(entries))
            }
        }

        deserializer.deserialize_any(OrderedVisitor)
    }
}

fn ordered_from_serde(value: &Value) -> OrderedValue {
    match value {
        Value::Null => OrderedValue::Null,
        Value::Bool(value) => OrderedValue::Bool(*value),
        Value::Number(number) => OrderedValue::Number(number.as_f64().unwrap_or(0.0)),
        Value::String(text) => OrderedValue::String(text.clone()),
        Value::Array(items) => OrderedValue::Array(items.iter().map(ordered_from_serde).collect()),
        Value::Object(map) => OrderedValue::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), ordered_from_serde(value)))
                .collect(),
        ),
    }
}

fn get_entry<'a>(record: &'a [(String, OrderedValue)], key: &str) -> Option<&'a OrderedValue> {
    record
        .iter()
        .find(|(entry_key, _)| entry_key == key)
        .map(|(_, value)| value)
}

fn first_non_null<'a>(
    record: &'a [(String, OrderedValue)],
    keys: &[&str],
) -> Option<&'a OrderedValue> {
    for key in keys {
        if let Some(value) = get_entry(record, key) {
            if !matches!(value, OrderedValue::Null) {
                return Some(value);
            }
        }
    }
    None
}

fn array_index(key: &str) -> Option<u32> {
    if key.is_empty() || key.len() > 10 {
        return None;
    }
    if key == "0" {
        return Some(0);
    }
    if key.starts_with('0') || !key.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let value: u64 = key.parse().ok()?;
    if value < 4_294_967_295 {
        Some(value as u32)
    } else {
        None
    }
}

fn js_object_entries(entries: &[(String, OrderedValue)]) -> Vec<&(String, OrderedValue)> {
    let mut indexed: Vec<(u32, usize)> = Vec::new();
    let mut rest: Vec<usize> = Vec::new();
    for (index, (key, _)) in entries.iter().enumerate() {
        match array_index(key) {
            Some(numeric) => indexed.push((numeric, index)),
            None => rest.push(index),
        }
    }
    indexed.sort_by_key(|(numeric, _)| *numeric);
    let mut order: Vec<usize> = indexed.into_iter().map(|(_, index)| index).collect();
    order.extend(rest);
    order.into_iter().map(|index| &entries[index]).collect()
}

fn json_quote(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn format_js_number(value: f64) -> String {
    if !value.is_finite() {
        return "null".to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let magnitude = value.abs();
    if !(1e-6..1e21).contains(&magnitude) {
        if let Some((mantissa, exponent)) = format!("{value:e}").split_once('e') {
            if let Ok(exponent_number) = exponent.parse::<i32>() {
                let sign = if exponent_number >= 0 { "+" } else { "-" };
                return format!("{mantissa}e{sign}{}", exponent_number.abs());
            }
        }
    }
    value.to_string()
}

fn stringify_ordered(value: &OrderedValue) -> String {
    match value {
        OrderedValue::Null => "null".to_string(),
        OrderedValue::Bool(value) => value.to_string(),
        OrderedValue::Number(value) => format_js_number(*value),
        OrderedValue::String(text) => json_quote(text),
        OrderedValue::Array(items) => {
            let parts: Vec<String> = items.iter().map(stringify_ordered).collect();
            format!("[{}]", parts.join(","))
        }
        OrderedValue::Object(entries) => {
            let parts: Vec<String> = js_object_entries(entries)
                .into_iter()
                .map(|(key, value)| format!("{}:{}", json_quote(key), stringify_ordered(value)))
                .collect();
            format!("{{{}}}", parts.join(","))
        }
    }
}

/// Render a JSON value with compact JavaScript `JSON.stringify(value)`
/// semantics: integer-index object keys first, JS number spelling and raw
/// UTF-8 strings.
pub(crate) fn stringify_js(value: &Value) -> String {
    stringify_ordered(&ordered_from_serde(value))
}

/// Render a JSON value with JavaScript `JSON.stringify(value, null, 2)`
/// semantics: integer-index object keys first, JS number spelling and raw
/// UTF-8 strings. Used for prompt sections that embed a caller schema.
pub(crate) fn stringify_js_pretty(value: &Value) -> String {
    stringify_pretty(&ordered_from_serde(value), 0)
}

fn stringify_pretty(value: &OrderedValue, depth: usize) -> String {
    let indent = "  ".repeat(depth);
    let child_indent = "  ".repeat(depth + 1);
    match value {
        OrderedValue::Array(items) if items.is_empty() => "[]".to_string(),
        OrderedValue::Array(items) => {
            let parts: Vec<String> = items
                .iter()
                .map(|item| format!("{child_indent}{}", stringify_pretty(item, depth + 1)))
                .collect();
            format!("[\n{}\n{indent}]", parts.join(",\n"))
        }
        OrderedValue::Object(entries) if entries.is_empty() => "{}".to_string(),
        OrderedValue::Object(entries) => {
            let parts: Vec<String> = js_object_entries(entries)
                .into_iter()
                .map(|(key, value)| {
                    format!(
                        "{child_indent}{}: {}",
                        json_quote(key),
                        stringify_pretty(value, depth + 1)
                    )
                })
                .collect();
            format!("{{\n{}\n{indent}}}", parts.join(",\n"))
        }
        other => stringify_ordered(other),
    }
}

fn parse_json_value(text: &str) -> Option<OrderedValue> {
    match serde_json::from_str::<OrderedValue>(text) {
        Ok(value) => Some(value),
        Err(_) => {
            // A body with no comma cannot contain a trailing comma, so the
            // repair walk is skipped entirely.
            if !text.contains(',') {
                return None;
            }
            let repaired = repair_trailing_commas(text);
            serde_json::from_str::<OrderedValue>(&repaired).ok()
        }
    }
}

/// Drop a comma followed only by whitespace and a closing object or array,
/// skipping string literals so a `,}` inside an argument value is preserved.
fn repair_trailing_commas(text: &str) -> String {
    if !text.contains(',') {
        return text.to_string();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0usize;
    while index < chars.len() {
        let character = chars[index];
        if in_string {
            out.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if character == '"' {
            in_string = true;
            out.push(character);
            index += 1;
            continue;
        }
        if character == ',' {
            let mut next = index + 1;
            while next < chars.len() && is_fence_space_char(chars[next]) {
                next += 1;
            }
            let following = chars.get(next).copied();
            if following == Some('}') || following == Some(']') {
                index += 1;
                continue;
            }
        }
        out.push(character);
        index += 1;
    }
    out
}

/// Extract every complete top-level JSON object/array from `text`.
fn scan_top_level_json_values(text: &str) -> Vec<OrderedValue> {
    let mut values = Vec::new();
    let mut depth = 0usize;
    let mut start: Option<usize> = None;
    let mut in_string = false;
    let mut escaped = false;
    for (index, character) in text.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            continue;
        }
        if character == '"' {
            in_string = true;
            continue;
        }
        if character == '{' || character == '[' {
            if depth == 0 {
                start = Some(index);
                depth = 1;
            } else {
                depth += 1;
            }
            continue;
        }
        if character == '}' || character == ']' {
            if depth == 0 {
                continue;
            }
            depth -= 1;
            if depth == 0 {
                if let Some(start_index) = start {
                    let end = index + character.len_utf8();
                    if let Some(parsed) = parse_json_value(&text[start_index..end]) {
                        values.push(parsed);
                    }
                }
                start = None;
            }
        }
    }
    values
}

// ---------------------------------------------------------------- text helpers

/// JavaScript's `String.prototype.trim()` whitespace set.
fn is_js_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
            | '\u{FEFF}'
    )
}

fn is_js_whitespace_unit(unit: u16) -> bool {
    matches!(
        unit,
        0x0009..=0x000D
            | 0x0020
            | 0x00A0
            | 0x1680
            | 0x2000..=0x200A
            | 0x2028
            | 0x2029
            | 0x202F
            | 0x205F
            | 0x3000
            | 0xFEFF
    )
}

fn js_trim(value: &str) -> &str {
    value.trim_matches(is_js_whitespace)
}

fn js_trim_start(value: &str) -> &str {
    value.trim_start_matches(is_js_whitespace)
}

fn trim_start_units(units: &[u16]) -> usize {
    let mut index = 0usize;
    while index < units.len() && is_js_whitespace_unit(units[index]) {
        index += 1;
    }
    index
}

fn is_fence_space_char(character: char) -> bool {
    matches!(
        character,
        ' ' | '\t' | '\r' | '\n' | '\u{000C}' | '\u{000B}'
    )
}

fn is_fence_space_byte(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | 0x0c | 0x0b)
}

fn is_fence_label_char(character: char) -> bool {
    character.is_ascii_alphanumeric()
}

fn is_fence_label_unit(unit: u16) -> bool {
    matches!(unit, 0x30..=0x39 | 0x41..=0x5A | 0x61..=0x7A)
}

fn find_subsequence(haystack: &[u16], needle: &[u16]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    if needle.len() > haystack.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn partial_marker_length(text: &[u16], open: &[u16]) -> usize {
    let most = (open.len() - 1).min(text.len());
    for length in (1..=most).rev() {
        if text[text.len() - length..] == open[..length] {
            return length;
        }
    }
    0
}

/// Start index of the code fence stripped from the text before an envelope.
fn envelope_fence_start(text: &[u16]) -> Option<usize> {
    let mut end = text.len();
    if end > 0 && text[end - 1] == u16::from(b'\n') {
        end -= 1;
        if end > 0 && text[end - 1] == u16::from(b'\r') {
            end -= 1;
        }
    } else if end > 0 && text[end - 1] == u16::from(b'\r') {
        end -= 1;
    }
    while end > 0 && (text[end - 1] == u16::from(b' ') || text[end - 1] == u16::from(b'\t')) {
        end -= 1;
    }
    while end > 0 && is_fence_label_unit(text[end - 1]) {
        end -= 1;
    }
    if end < FENCE.len() || !is_backticks(&text[end - FENCE.len()..end]) {
        return None;
    }
    let start = end - FENCE.len();
    if text.len() - start <= FENCE_TAIL_LIMIT {
        Some(start)
    } else {
        None
    }
}

fn is_backticks(units: &[u16]) -> bool {
    units.len() == FENCE.len() && units.iter().all(|unit| *unit == u16::from(b'`'))
}

fn strip_envelope_fence(text: &[u16]) -> &[u16] {
    match envelope_fence_start(text) {
        Some(start) => &text[..start],
        None => text,
    }
}

fn envelope_fence_holdback(text: &[u16]) -> usize {
    let mut end = text.len();
    if end > 0 && text[end - 1] == u16::from(b'\n') {
        end -= 1;
        if end > 0 && text[end - 1] == u16::from(b'\r') {
            end -= 1;
        }
    } else if end > 0 && text[end - 1] == u16::from(b'\r') {
        end -= 1;
    }
    while end > 0 && (text[end - 1] == u16::from(b' ') || text[end - 1] == u16::from(b'\t')) {
        end -= 1;
    }
    while end > 0 && is_fence_label_unit(text[end - 1]) {
        end -= 1;
    }
    if end >= FENCE.len() && is_backticks(&text[end - FENCE.len()..end]) {
        let start = end - FENCE.len();
        return (text.len() - start).min(FENCE_TAIL_LIMIT);
    }
    let mut backticks = 0usize;
    while backticks < FENCE.len()
        && backticks < text.len()
        && text[text.len() - 1 - backticks] == u16::from(b'`')
    {
        backticks += 1;
    }
    backticks.min(FENCE_TAIL_LIMIT)
}

fn strip_opening_fence(text: &str) -> String {
    let trimmed = js_trim_start(text);
    if !trimmed.starts_with(FENCE) {
        return trimmed.to_string();
    }
    let bytes = trimmed.as_bytes();
    let mut index = FENCE.len();
    while index < bytes.len() && is_fence_label_char(bytes[index] as char) {
        index += 1;
    }
    while index < bytes.len() && is_fence_space_char(bytes[index] as char) {
        index += 1;
    }
    trimmed[index..].to_string()
}

fn strip_trailing_fence(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut end = text.len();
    while end > 0 && is_fence_space_byte(bytes[end - 1]) {
        end -= 1;
    }
    let without_trailing_space = &text[..end];
    if !without_trailing_space.ends_with(FENCE) {
        return without_trailing_space.to_string();
    }
    let without_bytes = without_trailing_space.as_bytes();
    let mut after = without_trailing_space.len() - FENCE.len();
    while after > 0 && is_fence_space_byte(without_bytes[after - 1]) {
        after -= 1;
    }
    without_trailing_space[..after].to_string()
}
