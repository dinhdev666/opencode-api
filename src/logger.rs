//! Structured logging with a Pino-compatible JSON shape.
//!
//! Port of `src/logger.ts`. Log lines carry the Pino numeric `level`, an ISO
//! `time`, the `service` and `instance` base fields, custom fields and `msg`.
//! Credential paths are censored with `[redacted]`, the `err` serializer keeps
//! only safe diagnostic fields, and the `req` serializer drops query strings
//! and headers.

use std::fmt;
use std::io::Write;
use std::sync::{Arc, OnceLock};

use serde_json::{Map, Value};

use crate::config::{Config, LogLevel};
use crate::errors::{AbortError, ApiError};
use crate::util::iso_timestamp_now;

pub use crate::config::LogLevel as LoggerLevel;

/// Structured fields attached to one log event.
///
/// Insertion order is preserved so JSON lines keep the Pino field order.
#[derive(Debug, Clone, Default)]
pub struct LogFields {
    entries: Vec<(String, Value)>,
}

impl LogFields {
    pub fn new() -> Self {
        Self::default()
    }

    fn set(&mut self, key: String, value: Value) {
        if let Some((_, existing)) = self
            .entries
            .iter_mut()
            .find(|(existing_key, _)| *existing_key == key)
        {
            *existing = value;
        } else {
            self.entries.push((key, value));
        }
    }

    /// Add an arbitrary JSON value under `key`.
    pub fn field(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.set(key.into(), value.into());
        self
    }

    pub fn string(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.field(key, Value::String(value.into()))
    }

    pub fn boolean(self, key: impl Into<String>, value: bool) -> Self {
        self.field(key, Value::Bool(value))
    }

    pub fn integer(self, key: impl Into<String>, value: i64) -> Self {
        self.field(key, Value::from(value))
    }

    pub fn unsigned(self, key: impl Into<String>, value: u64) -> Self {
        self.field(key, Value::from(value))
    }

    pub fn float(self, key: impl Into<String>, value: f64) -> Self {
        self.field(key, Value::from(value))
    }

    /// Attach an error under `err`, allow-listed to safe diagnostic fields.
    pub fn err(mut self, error: &(dyn std::error::Error + 'static)) -> Self {
        self.set("err".to_string(), error_log_value(error));
        self
    }

    /// Attach an `ApiError` under `err`.
    pub fn api_error(self, error: &ApiError) -> Self {
        self.err(error)
    }

    /// Attach a request under `req`, serialized without query strings/headers.
    pub fn req(mut self, request: RequestLog) -> Self {
        self.set("req".to_string(), request.into_value());
        self
    }
}

impl From<Value> for LogFields {
    fn from(value: Value) -> Self {
        match value {
            Value::Object(map) => Self {
                entries: map.into_iter().collect(),
            },
            _ => Self::new(),
        }
    }
}

impl From<()> for LogFields {
    fn from(_: ()) -> Self {
        Self::new()
    }
}

/// Request fields accepted by the `req` log serializer.
#[derive(Debug, Clone, Default)]
pub struct RequestLog {
    method: Option<String>,
    url: String,
    host: Option<String>,
    remote_address: Option<String>,
    remote_port: Option<u16>,
    version: Option<String>,
}

impl RequestLog {
    pub fn new(method: impl Into<String>, url: impl Into<String>) -> Self {
        Self {
            method: Some(method.into()),
            url: url.into(),
            ..Self::default()
        }
    }

    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    pub fn host_opt(mut self, host: Option<String>) -> Self {
        self.host = host;
        self
    }

    pub fn remote_address(mut self, address: impl Into<String>) -> Self {
        self.remote_address = Some(address.into());
        self
    }

    pub fn remote_port(mut self, port: u16) -> Self {
        self.remote_port = Some(port);
        self
    }

    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    fn into_value(self) -> Value {
        let mut map = Map::new();
        if let Some(method) = self.method {
            map.insert("method".to_string(), Value::String(method));
        }
        map.insert(
            "url".to_string(),
            Value::String(strip_query(&self.url).to_string()),
        );
        if let Some(version) = self.version {
            map.insert("version".to_string(), Value::String(version));
        }
        if let Some(host) = self.host {
            map.insert("host".to_string(), Value::String(host));
        }
        if let Some(address) = self.remote_address {
            map.insert("remoteAddress".to_string(), Value::String(address));
        }
        if let Some(port) = self.remote_port {
            map.insert("remotePort".to_string(), Value::from(port));
        }
        Value::Object(map)
    }
}

/// Safe `err` fields for any concrete error.
pub fn error_log_value(error: &(dyn std::error::Error + 'static)) -> Value {
    let stack = captured_stack();
    let mut map = Map::new();
    if let Some(api) = error.downcast_ref::<ApiError>() {
        map.insert("type".to_string(), Value::String("ApiError".to_string()));
        map.insert("message".to_string(), Value::String(api.message.clone()));
        map.insert("code".to_string(), Value::String(api.code.clone()));
        map.insert("status".to_string(), Value::from(api.status));
        map.insert(
            "kind".to_string(),
            Value::String(api.kind.as_str().to_string()),
        );
        map.insert(
            "stack".to_string(),
            Value::String(stack.clone()),
        );
    } else if error.downcast_ref::<AbortError>().is_some() {
        map.insert("type".to_string(), Value::String("AbortError".to_string()));
        map.insert(
            "message".to_string(),
            Value::String("AbortError".to_string()),
        );
        map.insert(
            "stack".to_string(),
            Value::String(stack.clone()),
        );
    } else {
        map.insert("type".to_string(), Value::String("Error".to_string()));
        map.insert("message".to_string(), Value::String(error.to_string()));
        map.insert(
            "stack".to_string(),
            Value::String(stack),
        );
    }
    Value::Object(map)
}

fn captured_stack() -> String {
    let backtrace = std::backtrace::Backtrace::capture();
    if backtrace.status() == std::backtrace::BacktraceStatus::Captured {
        backtrace.to_string()
    } else {
        String::new()
    }
}

type Sink = Arc<dyn Fn(&str) + Send + Sync>;

struct LoggerInner {
    level: LogLevel,
    pretty: bool,
    instance_id: String,
    sink: Sink,
}

/// Cloneable structured logger.
#[derive(Clone)]
pub struct Logger {
    inner: Arc<LoggerInner>,
}

impl fmt::Debug for Logger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Logger")
            .field("level", &self.inner.level)
            .field("pretty", &self.inner.pretty)
            .field("instance_id", &self.inner.instance_id)
            .finish()
    }
}

impl Logger {
    /// Build the process logger writing to stdout.
    pub fn new(config: &Config) -> Self {
        let sink: Sink = Arc::new(|line: &str| {
            let mut stdout = std::io::stdout().lock();
            let _ = stdout.write_all(line.as_bytes());
            let _ = stdout.write_all(b"\n");
            let _ = stdout.flush();
        });
        Self::from_parts(
            config.log_level,
            config.instance_id.clone(),
            config.log_pretty,
            sink,
        )
    }

    /// Build a logger whose lines go to a custom sink (no trailing newline).
    pub fn with_sink<F>(config: &Config, sink: F) -> Self
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        Self::from_parts(
            config.log_level,
            config.instance_id.clone(),
            config.log_pretty,
            Arc::new(sink),
        )
    }

    fn from_parts(level: LogLevel, instance_id: String, pretty: bool, sink: Sink) -> Self {
        Self {
            inner: Arc::new(LoggerInner {
                level,
                pretty,
                instance_id,
                sink,
            }),
        }
    }

    pub fn level(&self) -> LogLevel {
        self.inner.level
    }

    pub fn pretty(&self) -> bool {
        self.inner.pretty
    }

    pub fn instance_id(&self) -> &str {
        &self.inner.instance_id
    }

    pub fn enabled(&self, level: LogLevel) -> bool {
        level.enabled_under(self.inner.level)
    }

    /// Emit one event at `level`.
    pub fn log(&self, level: LogLevel, fields: impl Into<LogFields>, msg: &str) {
        if !self.enabled(level) {
            return;
        }
        let time = iso_timestamp_now();
        let fields = process_fields(fields.into());
        let line = if self.inner.pretty {
            format_pretty(level, &time, &self.inner.instance_id, msg, &fields)
        } else {
            format_json(level, &time, &self.inner.instance_id, msg, &fields)
        };
        (self.inner.sink)(&line);
    }

    pub fn trace(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Trace, fields, msg);
    }

    pub fn debug(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Debug, fields, msg);
    }

    pub fn info(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Info, fields, msg);
    }

    pub fn warn(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Warn, fields, msg);
    }

    pub fn error(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Error, fields, msg);
    }

    pub fn fatal(&self, fields: impl Into<LogFields>, msg: &str) {
        self.log(LogLevel::Fatal, fields, msg);
    }

    pub fn trace_msg(&self, msg: &str) {
        self.trace(LogFields::new(), msg);
    }

    pub fn debug_msg(&self, msg: &str) {
        self.debug(LogFields::new(), msg);
    }

    pub fn info_msg(&self, msg: &str) {
        self.info(LogFields::new(), msg);
    }

    pub fn warn_msg(&self, msg: &str) {
        self.warn(LogFields::new(), msg);
    }

    pub fn error_msg(&self, msg: &str) {
        self.error(LogFields::new(), msg);
    }

    pub fn fatal_msg(&self, msg: &str) {
        self.fatal(LogFields::new(), msg);
    }
}

static GLOBAL_LOGGER: OnceLock<Logger> = OnceLock::new();

/// Build the process logger and install it as the global logger.
///
/// Calling this more than once returns a fresh logger but leaves the first
/// global instance in place, mirroring a process-wide logger.
pub fn init_logging(config: &Config) -> Logger {
    let logger = Logger::new(config);
    let _ = GLOBAL_LOGGER.set(logger.clone());
    logger
}

/// The logger installed by [`init_logging`], when present.
pub fn global_logger() -> Option<Logger> {
    GLOBAL_LOGGER.get().cloned()
}

fn is_sensitive_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "authorization"
            | "x-api-key"
            | "api-key"
            | "password"
            | "apikey"
            | "api_key"
            | "upstreampassword"
            | "upstream_password"
            | "upstreambody"
            | "upstream_body"
            | "details"
    )
}

fn process_fields(fields: LogFields) -> Vec<(String, Value)> {
    fields
        .entries
        .into_iter()
        .map(|(key, value)| {
            let processed = if is_sensitive_key(&key) {
                Value::String("[redacted]".to_string())
            } else {
                match key.as_str() {
                    "err" => serialize_err_value(&value),
                    "req" => serialize_req_value(&value),
                    _ => redact_value(&value),
                }
            };
            (key, processed)
        })
        .collect()
}

fn redact_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, field) in map {
                let processed = if is_sensitive_key(key) {
                    Value::String("[redacted]".to_string())
                } else {
                    match key.as_str() {
                        "err" => serialize_err_value(field),
                        "req" => serialize_req_value(field),
                        _ => redact_value(field),
                    }
                };
                out.insert(key.clone(), processed);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_value).collect()),
        other => other.clone(),
    }
}

fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => text.clone(),
        Value::Array(items) => items.iter().map(js_string).collect::<Vec<_>>().join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

fn serialize_err_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for key in ["type", "message", "code", "status", "kind", "stack"] {
                if let Some(field) = map.get(key) {
                    out.insert(key.to_string(), redact_value(field));
                }
            }
            Value::Object(out)
        }
        Value::Array(_) => Value::Object(Map::new()),
        other => {
            let mut out = Map::new();
            out.insert("message".to_string(), Value::String(js_string(other)));
            Value::Object(out)
        }
    }
}

fn strip_query(url: &str) -> &str {
    url.split('?').next().unwrap_or("")
}

fn serialize_req_value(value: &Value) -> Value {
    let mut out = Map::new();
    let Some(map) = value.as_object() else {
        out.insert("url".to_string(), Value::String(String::new()));
        return Value::Object(out);
    };
    if let Some(method) = map.get("method") {
        if !method.is_null() {
            out.insert("method".to_string(), method.clone());
        }
    }
    let url = map.get("url").and_then(Value::as_str).unwrap_or("");
    out.insert(
        "url".to_string(),
        Value::String(strip_query(url).to_string()),
    );
    let version = map.get("version").and_then(Value::as_str).or_else(|| {
        map.get("headers")
            .and_then(Value::as_object)
            .and_then(|headers| headers.get("accept-version"))
            .and_then(Value::as_str)
    });
    if let Some(version) = version {
        out.insert("version".to_string(), Value::String(version.to_string()));
    }
    if let Some(host) = map.get("host") {
        if !host.is_null() {
            out.insert("host".to_string(), host.clone());
        }
    }
    let remote_address = map.get("remoteAddress").or_else(|| map.get("ip"));
    if let Some(address) = remote_address {
        if !address.is_null() {
            out.insert("remoteAddress".to_string(), address.clone());
        }
    }
    let remote_port = map.get("remotePort").or_else(|| {
        map.get("socket")
            .and_then(Value::as_object)
            .and_then(|socket| socket.get("remotePort"))
    });
    if let Some(port) = remote_port {
        if !port.is_null() {
            out.insert("remotePort".to_string(), port.clone());
        }
    }
    Value::Object(out)
}

fn push_json_entry(out: &mut String, first: &mut bool, key: &str, value: &Value) {
    if !*first {
        out.push(',');
    }
    *first = false;
    out.push_str(&Value::String(key.to_string()).to_string());
    out.push(':');
    out.push_str(&value.to_string());
}

fn fields_object(fields: &[(String, Value)]) -> String {
    let mut out = String::from("{");
    let mut first = true;
    for (key, value) in fields {
        push_json_entry(&mut out, &mut first, key, value);
    }
    out.push('}');
    out
}

fn format_json(
    level: LogLevel,
    time: &str,
    instance_id: &str,
    msg: &str,
    fields: &[(String, Value)],
) -> String {
    let mut out = String::from("{");
    let mut first = true;
    let mut seen = std::collections::HashSet::new();
    for key in ["level", "time", "service", "instance", "msg"] {
        seen.insert(key);
    }
    push_json_entry(&mut out, &mut first, "level", &Value::from(level.number()));
    push_json_entry(
        &mut out,
        &mut first,
        "time",
        &Value::String(time.to_string()),
    );
    push_json_entry(
        &mut out,
        &mut first,
        "service",
        &Value::String("opencode-api".to_string()),
    );
    push_json_entry(
        &mut out,
        &mut first,
        "instance",
        &Value::String(instance_id.to_string()),
    );
    for (key, value) in fields {
        if !seen.insert(key.as_str()) {
            continue;
        }
        push_json_entry(&mut out, &mut first, key, value);
    }
    push_json_entry(&mut out, &mut first, "msg", &Value::String(msg.to_string()));
    out.push('}');
    out
}

fn format_pretty(
    level: LogLevel,
    time: &str,
    instance_id: &str,
    msg: &str,
    fields: &[(String, Value)],
) -> String {
    let mut line = format!(
        "[{time}] {} ({instance_id}): {msg}",
        level.as_str().to_ascii_uppercase()
    );
    if !fields.is_empty() {
        line.push(' ');
        line.push_str(&fields_object(fields));
    }
    line
}

/// Emit an info event through a logger.
#[macro_export]
macro_rules! log_info {
    ($log:expr, $msg:expr $(,)?) => {
        $log.info_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.info($fields, $msg)
    };
}

/// Emit a warn event through a logger.
#[macro_export]
macro_rules! log_warn {
    ($log:expr, $msg:expr $(,)?) => {
        $log.warn_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.warn($fields, $msg)
    };
}

/// Emit an error event through a logger.
#[macro_export]
macro_rules! log_error {
    ($log:expr, $msg:expr $(,)?) => {
        $log.error_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.error($fields, $msg)
    };
}

/// Emit a debug event through a logger.
#[macro_export]
macro_rules! log_debug {
    ($log:expr, $msg:expr $(,)?) => {
        $log.debug_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.debug($fields, $msg)
    };
}

/// Emit a trace event through a logger.
#[macro_export]
macro_rules! log_trace {
    ($log:expr, $msg:expr $(,)?) => {
        $log.trace_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.trace($fields, $msg)
    };
}

/// Emit a fatal event through a logger.
#[macro_export]
macro_rules! log_fatal {
    ($log:expr, $msg:expr $(,)?) => {
        $log.fatal_msg($msg)
    };
    ($log:expr, $fields:expr, $msg:expr $(,)?) => {
        $log.fatal($fields, $msg)
    };
}
