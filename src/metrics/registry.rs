//! Bounded Prometheus metrics with prom-client-compatible text exposition.
//!
//! Port of `src/metrics/registry.ts`. The pinned `prometheus` crate's encoder
//! orders labels differently (and does not expose the exact `prom-client`
//! histogram/TYPE/HELP layout), so this module keeps a small internal registry
//! whose exposition is byte-compatible with `prom-client` 15 for every
//! application series and the default `process_*`/`nodejs_*` collectors that
//! `collectDefaultMetrics({ prefix })` registers when metrics are enabled.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::logger::{LogFields, Logger};

/// Content type returned by the `/metrics` route.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Default metric name prefix.
pub const DEFAULT_PREFIX: &str = "opencode_api_";

/// Closed set of `error_code` label values, so a chatty or compromised upstream
/// cannot grow the registry without bound (`docs/ARCHITECTURE.md` §4.3).
pub const COMPLETION_ERROR_CODES: &[&str] = &[
    // Gateway error codes (`ApiError.code`).
    "invalid_request",
    "unsupported_parameter",
    "unsupported_file_reference",
    "unsupported_modality",
    "invalid_attachment",
    "attachment_omitted",
    "attachment_download_failed",
    "attachment_too_large",
    "attachment_not_found",
    "attachment_path_forbidden",
    "remote_media_disabled",
    "local_files_disabled",
    "private_media_blocked",
    "model_not_found",
    "model_disabled",
    "rate_limit_exceeded",
    "request_cancelled",
    "metrics_disabled",
    "event_stream_unavailable",
    "event_stream_lost",
    "upstream_unauthorized",
    "upstream_invalid_json",
    "upstream_timeout",
    "upstream_unreachable",
    "upstream_unavailable",
    // Provider codes documented in `docs/API.md` and `docs/ARCHITECTURE.md` §2.
    "provider.free-limit",
    "provider.rate-limit",
    "provider.unavailable",
    "provider.not-found",
    "provider.error",
    "overloaded_error",
    // The `ApiError.kind` values, used whenever a caller did not set an explicit code.
    "invalid_request_error",
    "authentication_error",
    "permission_error",
    "not_found_error",
    "rate_limit_error",
    "upstream_error",
    "timeout_error",
    "internal_error",
    "not_implemented_error",
];

/// Fallback label value for an unmapped upstream error code.
pub const OTHER_ERROR_CODE: &str = "other";

fn is_http_status_code(code: &str) -> bool {
    let Some(rest) = code.strip_prefix("http_") else {
        return false;
    };
    rest.len() == 3 && rest.bytes().all(|byte| byte.is_ascii_digit())
}

/// Classification of an `ApiError.code` against the bounded label vocabulary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricErrorCode {
    /// Label value to record (`code` itself, empty, or `"other"`).
    pub label: String,
    /// True when the raw code was outside the allow-list and became `"other"`.
    pub unmapped: bool,
}

/// Classify an `ApiError.code` and expose whether it was unmapped.
///
/// Completion code should use this result (or
/// [`metric_error_code_with_logger`]) to preserve the Node debug event
/// `{ code } "unmapped upstream error code reported as other"`.
pub fn classify_metric_error_code(code: &str) -> MetricErrorCode {
    if code.is_empty() || COMPLETION_ERROR_CODES.contains(&code) || is_http_status_code(code) {
        return MetricErrorCode {
            label: code.to_string(),
            unmapped: false,
        };
    }
    MetricErrorCode {
        label: OTHER_ERROR_CODE.to_string(),
        unmapped: true,
    }
}

/// Map an `ApiError.code` onto the bounded `error_code` label vocabulary.
///
/// An empty code (a successful turn) passes through unchanged. Everything
/// outside the allow-list and `http_<status>` becomes `"other"`.
pub fn metric_error_code(code: &str) -> String {
    classify_metric_error_code(code).label
}

/// Map an error code and log the Node-compatible debug event for unmapped
/// codes.
///
/// Node logs `log.debug({ code }, "unmapped upstream error code reported as
/// other")` in the completion layer. Rust completion code must call this helper
/// (or inspect [`classify_metric_error_code`]) instead of calling the silent
/// [`metric_error_code`] when recording completion outcomes. The registry
/// still filters `error_code` as a safety net, but that filter cannot recover
/// the lost debug event.
pub fn metric_error_code_with_logger(code: &str, log: &Logger) -> String {
    let classified = classify_metric_error_code(code);
    if classified.unmapped {
        log.debug(
            LogFields::new().field("code", code),
            "unmapped upstream error code reported as other",
        );
    }
    classified.label
}

/// Validation error from a metric mutation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MetricsError {
    #[error("metric {metric} has no label named \"{label}\"")]
    UnknownLabel { metric: String, label: String },
    #[error("metric {metric} received label \"{label}\" more than once")]
    DuplicateLabel { metric: String, label: String },
    #[error("metric {metric} is a counter and cannot decrease")]
    CounterDecrease { metric: String },
    #[error("metric {metric} received a non-finite value")]
    NonFiniteValue { metric: String },
}

#[derive(Debug, Clone)]
struct MetricMeta {
    name: String,
    help: &'static str,
    label_names: Vec<&'static str>,
    filter_error_code: bool,
}

impl MetricMeta {
    fn new(
        prefix: &str,
        suffix: &str,
        help: &'static str,
        label_names: &[&'static str],
        filter_error_code: bool,
    ) -> Self {
        Self {
            name: format!("{prefix}{suffix}"),
            help,
            label_names: label_names.to_vec(),
            filter_error_code,
        }
    }

    fn normalize_labels(
        &self,
        labels: &[(&str, &str)],
    ) -> Result<Vec<(String, String)>, MetricsError> {
        let mut provided: HashMap<&str, &str> = HashMap::new();
        for (key, value) in labels {
            if !self.label_names.contains(key) {
                return Err(MetricsError::UnknownLabel {
                    metric: self.name.clone(),
                    label: (*key).to_string(),
                });
            }
            if provided.insert(key, value).is_some() {
                return Err(MetricsError::DuplicateLabel {
                    metric: self.name.clone(),
                    label: (*key).to_string(),
                });
            }
        }
        let mut normalized = Vec::with_capacity(provided.len());
        for name in &self.label_names {
            if let Some(value) = provided.get(name) {
                let value = if self.filter_error_code && *name == "error_code" {
                    metric_error_code(value)
                } else if *name == "method" {
                    metric_http_method(value)
                } else {
                    (*value).to_string()
                };
                normalized.push(((*name).to_string(), value));
            }
        }
        Ok(normalized)
    }
}

/// Fold arbitrary HTTP methods into a closed label vocabulary.
pub fn metric_http_method(value: &str) -> String {
    match value {
        "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS" => value.to_string(),
        _ => "other".to_string(),
    }
}

type LabelSet = Vec<(String, String)>;

struct SeriesSet<T> {
    order: Vec<(LabelSet, T)>,
    index: HashMap<LabelSet, usize>,
}

impl<T> SeriesSet<T> {
    fn new() -> Self {
        Self {
            order: Vec::new(),
            index: HashMap::new(),
        }
    }

    fn get(&self, key: &LabelSet) -> Option<&T> {
        self.index
            .get(key)
            .and_then(|index| self.order.get(*index))
            .map(|(_, value)| value)
    }

    fn get_or_insert_with(&mut self, key: LabelSet, default: impl FnOnce() -> T) -> &mut T {
        if let Some(index) = self.index.get(&key).copied() {
            return &mut self.order[index].1;
        }
        let index = self.order.len();
        self.index.insert(key.clone(), index);
        self.order.push((key, default()));
        &mut self.order[index].1
    }

    fn iter(&self) -> impl Iterator<Item = (&LabelSet, &T)> {
        self.order.iter().map(|(labels, value)| (labels, value))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn escape_help(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            '"' => escaped.push_str("\\\""),
            other => escaped.push(other),
        }
    }
    escaped
}

fn format_number(value: f64) -> String {
    if value.is_nan() {
        // prom-client's `getValueAsString` spells NaN as `Nan`.
        return "Nan".to_string();
    }
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let magnitude = value.abs();
    if !(1e-6..1e21).contains(&magnitude) {
        // JavaScript's Number#toString switches to exponential notation below
        // 1e-6 and at/above 1e21; prom-client writes `String(number)`.
        if let Some((mantissa, exponent)) = format!("{value:e}").split_once('e') {
            if let Ok(exponent_number) = exponent.parse::<i32>() {
                let sign = if exponent_number >= 0 { "+" } else { "-" };
                return format!("{mantissa}e{sign}{}", exponent_number.abs());
            }
        }
    }
    value.to_string()
}

fn format_labels(labels: &LabelSet, extra: Option<(&str, &str)>) -> String {
    let mut parts = Vec::new();
    if let Some((name, value)) = extra {
        parts.push(format!("{name}=\"{}\"", escape_label_value(value)));
    }
    for (name, value) in labels {
        parts.push(format!("{name}=\"{}\"", escape_label_value(value)));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", parts.join(","))
    }
}

fn family_header(name: &str, help: &str, kind: &str) -> String {
    format!("# HELP {name} {}\n# TYPE {name} {kind}", escape_help(help))
}

/// Monotonic counter.
#[derive(Clone)]
pub struct Counter {
    inner: Arc<CounterInner>,
}

struct CounterInner {
    meta: MetricMeta,
    series: Mutex<SeriesSet<f64>>,
}

impl Counter {
    fn new(meta: MetricMeta) -> Self {
        Self {
            inner: Arc::new(CounterInner {
                meta,
                series: Mutex::new(SeriesSet::new()),
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.inner.meta.name
    }

    pub fn help(&self) -> &'static str {
        self.inner.meta.help
    }

    pub fn label_names(&self) -> &[&'static str] {
        &self.inner.meta.label_names
    }

    pub fn try_inc(&self, labels: &[(&str, &str)], value: f64) -> Result<(), MetricsError> {
        let name = self.name().to_string();
        if !value.is_finite() {
            return Err(MetricsError::NonFiniteValue { metric: name });
        }
        if value < 0.0 {
            return Err(MetricsError::CounterDecrease { metric: name });
        }
        let key = self.inner.meta.normalize_labels(labels)?;
        let mut series = lock(&self.inner.series);
        let value_ref = series.get_or_insert_with(key, || 0.0);
        *value_ref += value;
        Ok(())
    }

    pub fn inc(&self, labels: &[(&str, &str)], value: f64) {
        let _ = self.try_inc(labels, value);
    }

    pub fn inc_one(&self, labels: &[(&str, &str)]) {
        self.inc(labels, 1.0);
    }

    pub fn get(&self, labels: &[(&str, &str)]) -> f64 {
        let Ok(key) = self.inner.meta.normalize_labels(labels) else {
            return 0.0;
        };
        let series = lock(&self.inner.series);
        series.get(&key).copied().unwrap_or(0.0)
    }

    fn render_family(&self) -> String {
        let name = self.name();
        let mut out = family_header(name, self.help(), "counter");
        let series = lock(&self.inner.series);
        for (labels, value) in series.iter() {
            out.push('\n');
            out.push_str(name);
            out.push_str(&format_labels(labels, None));
            out.push(' ');
            out.push_str(&format_number(*value));
        }
        out
    }
}

/// Gauge that can be set, incremented and decremented.
#[derive(Clone)]
pub struct Gauge {
    inner: Arc<GaugeInner>,
}

struct GaugeInner {
    meta: MetricMeta,
    series: Mutex<SeriesSet<f64>>,
}

impl Gauge {
    fn new(meta: MetricMeta) -> Self {
        let mut series = SeriesSet::new();
        if meta.label_names.is_empty() {
            series.get_or_insert_with(Vec::new(), || 0.0);
        }
        Self {
            inner: Arc::new(GaugeInner {
                meta,
                series: Mutex::new(series),
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.inner.meta.name
    }

    pub fn help(&self) -> &'static str {
        self.inner.meta.help
    }

    pub fn label_names(&self) -> &[&'static str] {
        &self.inner.meta.label_names
    }

    pub fn try_set(&self, labels: &[(&str, &str)], value: f64) -> Result<(), MetricsError> {
        if !value.is_finite() {
            return Err(MetricsError::NonFiniteValue {
                metric: self.name().to_string(),
            });
        }
        let key = self.inner.meta.normalize_labels(labels)?;
        let mut series = lock(&self.inner.series);
        *series.get_or_insert_with(key, || 0.0) = value;
        Ok(())
    }

    pub fn try_inc(&self, labels: &[(&str, &str)], value: f64) -> Result<(), MetricsError> {
        if !value.is_finite() {
            return Err(MetricsError::NonFiniteValue {
                metric: self.name().to_string(),
            });
        }
        let key = self.inner.meta.normalize_labels(labels)?;
        let mut series = lock(&self.inner.series);
        *series.get_or_insert_with(key, || 0.0) += value;
        Ok(())
    }

    pub fn try_dec(&self, labels: &[(&str, &str)], value: f64) -> Result<(), MetricsError> {
        self.try_inc(labels, -value)
    }

    pub fn set(&self, labels: &[(&str, &str)], value: f64) {
        let _ = self.try_set(labels, value);
    }

    pub fn inc(&self, labels: &[(&str, &str)], value: f64) {
        let _ = self.try_inc(labels, value);
    }

    pub fn inc_one(&self, labels: &[(&str, &str)]) {
        self.inc(labels, 1.0);
    }

    pub fn dec(&self, labels: &[(&str, &str)], value: f64) {
        let _ = self.try_dec(labels, value);
    }

    pub fn dec_one(&self, labels: &[(&str, &str)]) {
        self.dec(labels, 1.0);
    }

    pub fn get(&self, labels: &[(&str, &str)]) -> f64 {
        let Ok(key) = self.inner.meta.normalize_labels(labels) else {
            return 0.0;
        };
        let series = lock(&self.inner.series);
        series.get(&key).copied().unwrap_or(0.0)
    }

    fn render_family(&self) -> String {
        let name = self.name();
        let mut out = family_header(name, self.help(), "gauge");
        let series = lock(&self.inner.series);
        for (labels, value) in series.iter() {
            out.push('\n');
            out.push_str(name);
            out.push_str(&format_labels(labels, None));
            out.push(' ');
            out.push_str(&format_number(*value));
        }
        out
    }
}

/// Cumulative histogram with explicit bucket bounds.
#[derive(Clone)]
pub struct Histogram {
    inner: Arc<HistogramInner>,
}

struct HistogramInner {
    meta: MetricMeta,
    bounds: Vec<f64>,
    bound_strings: Vec<String>,
    series: Mutex<SeriesSet<HistogramSeries>>,
}

struct HistogramSeries {
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    fn new(meta: MetricMeta, bounds: &[f64]) -> Self {
        Self {
            inner: Arc::new(HistogramInner {
                meta,
                bounds: bounds.to_vec(),
                bound_strings: bounds.iter().map(|bound| format_number(*bound)).collect(),
                series: Mutex::new(SeriesSet::new()),
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.inner.meta.name
    }

    pub fn help(&self) -> &'static str {
        self.inner.meta.help
    }

    pub fn label_names(&self) -> &[&'static str] {
        &self.inner.meta.label_names
    }

    pub fn buckets(&self) -> &[f64] {
        &self.inner.bounds
    }

    pub fn try_observe(&self, labels: &[(&str, &str)], value: f64) -> Result<(), MetricsError> {
        let name = self.name().to_string();
        if !value.is_finite() {
            return Err(MetricsError::NonFiniteValue { metric: name });
        }
        let key = self.inner.meta.normalize_labels(labels)?;
        let mut series = lock(&self.inner.series);
        let buckets_len = self.inner.bounds.len();
        let entry = series.get_or_insert_with(key, || HistogramSeries {
            buckets: vec![0; buckets_len],
            sum: 0.0,
            count: 0,
        });
        entry.count += 1;
        entry.sum += value;
        for (index, bound) in self.inner.bounds.iter().enumerate() {
            if value <= *bound {
                entry.buckets[index] += 1;
            }
        }
        Ok(())
    }

    pub fn observe(&self, labels: &[(&str, &str)], value: f64) {
        let _ = self.try_observe(labels, value);
    }

    pub fn count(&self, labels: &[(&str, &str)]) -> u64 {
        let Ok(key) = self.inner.meta.normalize_labels(labels) else {
            return 0;
        };
        let series = lock(&self.inner.series);
        series.get(&key).map(|entry| entry.count).unwrap_or(0)
    }

    pub fn sum(&self, labels: &[(&str, &str)]) -> f64 {
        let Ok(key) = self.inner.meta.normalize_labels(labels) else {
            return 0.0;
        };
        let series = lock(&self.inner.series);
        series.get(&key).map(|entry| entry.sum).unwrap_or(0.0)
    }

    fn render_family(&self) -> String {
        let name = self.name();
        let mut out = family_header(name, self.help(), "histogram");
        let series = lock(&self.inner.series);
        for (labels, entry) in series.iter() {
            for (index, bound) in self.inner.bound_strings.iter().enumerate() {
                out.push('\n');
                out.push_str(name);
                out.push_str("_bucket");
                out.push_str(&format_labels(labels, Some(("le", bound))));
                out.push(' ');
                out.push_str(&format_number(entry.buckets[index] as f64));
            }
            out.push('\n');
            out.push_str(name);
            out.push_str("_bucket");
            out.push_str(&format_labels(labels, Some(("le", "+Inf"))));
            out.push(' ');
            out.push_str(&format_number(entry.count as f64));

            out.push('\n');
            out.push_str(name);
            out.push_str("_sum");
            out.push_str(&format_labels(labels, None));
            out.push(' ');
            out.push_str(&format_number(entry.sum));

            out.push('\n');
            out.push_str(name);
            out.push_str("_count");
            out.push_str(&format_labels(labels, None));
            out.push(' ');
            out.push_str(&format_number(entry.count as f64));
        }
        out
    }
}

/// Default GC histogram buckets from `prom-client/lib/metrics/gc.js`.
pub const DEFAULT_GC_DURATION_BUCKETS: [f64; 6] = [0.001, 0.01, 0.1, 1.0, 2.0, 5.0];

const HEAP_SPACES: [&str; 13] = [
    "read_only",
    "new",
    "old",
    "code",
    "shared",
    "trusted",
    "shared_trusted",
    "new_large_object",
    "large_object",
    "code_large_object",
    "shared_large_object",
    "shared_trusted_large_object",
    "trusted_large_object",
];

const EVENT_LOOP_LAG_MIN_INITIAL_SECONDS: f64 = 9_223_372_036.854_776;

/// Snapshot of Unix process CPU time (microseconds, cumulative).
#[cfg(unix)]
fn current_cpu_micros() -> (i128, i128) {
    // SAFETY: `getrusage` writes into a valid, initialised `rusage` on return
    // of 0; the pointer is derived from a stack `MaybeUninit` of the correct
    // type. The call has no aliasing or thread-safety requirements.
    unsafe {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) == 0 {
            let usage = usage.assume_init();
            let user = usage.ru_utime.tv_sec as i128 * 1_000_000 + usage.ru_utime.tv_usec as i128;
            let system = usage.ru_stime.tv_sec as i128 * 1_000_000 + usage.ru_stime.tv_usec as i128;
            (user, system)
        } else {
            (0, 0)
        }
    }
}

#[cfg(not(unix))]
fn current_cpu_micros() -> (i128, i128) {
    (0, 0)
}

#[cfg(target_os = "linux")]
fn linux_status_bytes(field: &str) -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(field) {
            let rest = rest.strip_prefix(':')?.trim();
            let number = rest.strip_suffix(" kB").unwrap_or(rest).trim();
            return number.parse::<f64>().ok().map(|value| value * 1024.0);
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn resident_memory_bytes() -> Option<f64> {
    linux_status_bytes("VmRSS")
}

#[cfg(all(unix, not(target_os = "linux")))]
fn resident_memory_bytes() -> Option<f64> {
    // SAFETY: see `current_cpu_seconds`.
    unsafe {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) == 0 {
            let usage = usage.assume_init();
            let raw = usage.ru_maxrss as f64;
            // macOS reports peak RSS in bytes; other Unix platforms use KiB.
            let multiplier = if cfg!(target_os = "macos") {
                1.0
            } else {
                1024.0
            };
            Some(raw * multiplier)
        } else {
            None
        }
    }
}

#[cfg(not(unix))]
fn resident_memory_bytes() -> Option<f64> {
    None
}

#[cfg(target_os = "linux")]
fn virtual_memory_bytes() -> Option<f64> {
    linux_status_bytes("VmSize")
}

#[cfg(target_os = "linux")]
fn heap_bytes() -> Option<f64> {
    linux_status_bytes("VmData")
}

#[cfg(target_os = "linux")]
fn open_file_descriptors() -> Option<f64> {
    let count = std::fs::read_dir("/proc/self/fd").ok()?.count() as f64;
    // Minus one for the directory handle read_dir holds while iterating.
    Some((count - 1.0).max(0.0))
}

#[cfg(target_os = "linux")]
fn max_file_descriptors() -> Option<f64> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    for line in limits.lines() {
        if line.starts_with("Max open files") {
            // Max open files <soft> <hard> files
            return line
                .split_whitespace()
                .nth(3)
                .and_then(|value| value.parse::<f64>().ok());
        }
    }
    None
}

fn sample_without_labels(name: &str, value: f64) -> String {
    format!("{name} {}", format_number(value))
}

fn sample_with_labels(name: &str, labels: &[(&str, &str)], value: f64) -> String {
    let owned: LabelSet = labels
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    format!(
        "{name}{} {}",
        format_labels(&owned, None),
        format_number(value)
    )
}

fn family_with_samples(name: &str, help: &str, kind: &str, samples: Vec<String>) -> String {
    let mut out = family_header(name, help, kind);
    for sample in samples {
        out.push('\n');
        out.push_str(&sample);
    }
    out
}

fn single_sample_family(name: &str, help: &str, kind: &str, value: f64) -> String {
    family_with_samples(name, help, kind, vec![sample_without_labels(name, value)])
}

/// The default `prom-client` collectors (`collectDefaultMetrics`) registered
/// when `OPENCODE_METRICS_ENABLED` is true.
///
/// Names, HELP text, types, order, labels and histogram buckets mirror
/// `prom-client` 15. Dynamic values are runtime-specific: process CPU/memory
/// come from the OS, while Node.js/libuv/V8-only internals (event loop
/// delay, active libuv handles/requests, V8 heap spaces and GC) have no Rust
/// counterpart and are reported at their empty-process values (zeros, the
/// initial event-loop histogram sentinels, and no GC observations). All 27
/// non-Linux families are always present; Linux adds its four Node-only
/// procfs families (`process_virtual_memory_bytes`, `process_heap_bytes`,
/// `process_open_fds`, `process_max_fds`).
struct DefaultCollectors {
    prefix: String,
    start_time_seconds: f64,
    initial_cpu_user_micros: i128,
    initial_cpu_system_micros: i128,
}

impl DefaultCollectors {
    fn new(prefix: &str) -> Self {
        let (user, system) = current_cpu_micros();
        let start_time_seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64()
            .round();
        Self {
            prefix: prefix.to_string(),
            start_time_seconds,
            initial_cpu_user_micros: user,
            initial_cpu_system_micros: system,
        }
    }

    fn render_families(&self) -> Vec<String> {
        let prefix = &self.prefix;
        let mut families = Vec::new();

        // processCpuTotal
        let (current_user, current_system) = current_cpu_micros();
        let user_delta = (current_user - self.initial_cpu_user_micros).max(0);
        let system_delta = (current_system - self.initial_cpu_system_micros).max(0);
        let user = user_delta as f64 / 1_000_000.0;
        let system = system_delta as f64 / 1_000_000.0;
        let total = (user_delta + system_delta) as f64 / 1_000_000.0;
        families.push(single_sample_family(
            &format!("{prefix}process_cpu_user_seconds_total"),
            "Total user CPU time spent in seconds.",
            "counter",
            user,
        ));
        families.push(single_sample_family(
            &format!("{prefix}process_cpu_system_seconds_total"),
            "Total system CPU time spent in seconds.",
            "counter",
            system,
        ));
        families.push(single_sample_family(
            &format!("{prefix}process_cpu_seconds_total"),
            "Total user and system CPU time spent in seconds.",
            "counter",
            total,
        ));

        // processStartTime
        families.push(single_sample_family(
            &format!("{prefix}process_start_time_seconds"),
            "Start time of the process since unix epoch in seconds.",
            "gauge",
            self.start_time_seconds,
        ));

        // osMemoryHeap (Linux registers resident, virtual and heap; others
        // register resident only).
        families.push(single_sample_family(
            &format!("{prefix}process_resident_memory_bytes"),
            "Resident memory size in bytes.",
            "gauge",
            resident_memory_bytes().unwrap_or(0.0),
        ));
        #[cfg(target_os = "linux")]
        {
            families.push(single_sample_family(
                &format!("{prefix}process_virtual_memory_bytes"),
                "Virtual memory size in bytes.",
                "gauge",
                virtual_memory_bytes().unwrap_or(0.0),
            ));
            families.push(single_sample_family(
                &format!("{prefix}process_heap_bytes"),
                "Process heap size in bytes.",
                "gauge",
                heap_bytes().unwrap_or(0.0),
            ));

            // processOpenFileDescriptors / processMaxFileDescriptors
            families.push(single_sample_family(
                &format!("{prefix}process_open_fds"),
                "Number of open file descriptors.",
                "gauge",
                open_file_descriptors().unwrap_or(0.0),
            ));
            families.push(single_sample_family(
                &format!("{prefix}process_max_fds"),
                "Maximum number of open file descriptors.",
                "gauge",
                max_file_descriptors().unwrap_or(0.0),
            ));
        }

        // eventLoopLag: no Node/libuv event loop exists here. These are the
        // initial gauges prom-client exposes before its monitor has samples.
        let event_loop = [
            (
                "nodejs_eventloop_lag_seconds",
                "Lag of event loop in seconds.",
                0.0,
            ),
            (
                "nodejs_eventloop_lag_min_seconds",
                "The minimum recorded event loop delay.",
                EVENT_LOOP_LAG_MIN_INITIAL_SECONDS,
            ),
            (
                "nodejs_eventloop_lag_max_seconds",
                "The maximum recorded event loop delay.",
                0.0,
            ),
            (
                "nodejs_eventloop_lag_mean_seconds",
                "The mean of the recorded event loop delays.",
                f64::NAN,
            ),
            (
                "nodejs_eventloop_lag_stddev_seconds",
                "The standard deviation of the recorded event loop delays.",
                f64::NAN,
            ),
            (
                "nodejs_eventloop_lag_p50_seconds",
                "The 50th percentile of the recorded event loop delays.",
                0.0,
            ),
            (
                "nodejs_eventloop_lag_p90_seconds",
                "The 90th percentile of the recorded event loop delays.",
                0.0,
            ),
            (
                "nodejs_eventloop_lag_p99_seconds",
                "The 99th percentile of the recorded event loop delays.",
                0.0,
            ),
        ];
        for (suffix, help, value) in event_loop {
            families.push(single_sample_family(
                &format!("{prefix}{suffix}"),
                help,
                "gauge",
                value,
            ));
        }

        // processResources / processHandles / processRequests. There are no
        // libuv handles to group by `type`, so the breakdown gauges have no
        // series and the totals are zero.
        for (plural, help, total_help) in [
            (
                "nodejs_active_resources",
                "Number of active resources that are currently keeping the event loop alive, grouped by async resource type.",
                "Total number of active resources.",
            ),
            (
                "nodejs_active_handles",
                "Number of active libuv handles grouped by handle type. Every handle type is C++ class name.",
                "Total number of active handles.",
            ),
            (
                "nodejs_active_requests",
                "Number of active libuv requests grouped by request type. Every request type is C++ class name.",
                "Total number of active requests.",
            ),
        ] {
            families.push(family_header(
                &format!("{prefix}{plural}"),
                help,
                "gauge",
            ));
            families.push(single_sample_family(
                &format!("{prefix}{plural}_total"),
                total_help,
                "gauge",
                0.0,
            ));
        }

        // heapSizeAndUsed
        families.push(single_sample_family(
            &format!("{prefix}nodejs_heap_size_total_bytes"),
            "Process heap size from Node.js in bytes.",
            "gauge",
            0.0,
        ));
        families.push(single_sample_family(
            &format!("{prefix}nodejs_heap_size_used_bytes"),
            "Process heap size used from Node.js in bytes.",
            "gauge",
            0.0,
        ));
        families.push(single_sample_family(
            &format!("{prefix}nodejs_external_memory_bytes"),
            "Node.js external memory size in bytes.",
            "gauge",
            0.0,
        ));

        // heapSpacesSizeAndUsed: the 13 V8 heap spaces are reported empty.
        for (metric, help) in [
            (
                "total",
                "Process heap space size total from Node.js in bytes.",
            ),
            (
                "used",
                "Process heap space size used from Node.js in bytes.",
            ),
            (
                "available",
                "Process heap space size available from Node.js in bytes.",
            ),
        ] {
            let name = format!("{prefix}nodejs_heap_space_size_{metric}_bytes");
            let samples = HEAP_SPACES
                .iter()
                .map(|space| sample_with_labels(&name, &[("space", space)], 0.0))
                .collect();
            families.push(family_with_samples(&name, help, "gauge", samples));
        }

        // version
        let version = format!("v{}", crate::version::VERSION);
        let mut segments = crate::version::VERSION.split('.');
        let major = segments.next().unwrap_or("0");
        let minor = segments.next().unwrap_or("0");
        let patch = segments.next().unwrap_or("0");
        let name = format!("{prefix}nodejs_version_info");
        families.push(family_with_samples(
            &name,
            "Node.js version info.",
            "gauge",
            vec![sample_with_labels(
                &name,
                &[
                    ("version", version.as_str()),
                    ("major", major),
                    ("minor", minor),
                    ("patch", patch),
                ],
                1.0,
            )],
        ));

        // gc: Rust has no V8 garbage collector, so the histogram is registered
        // with the same buckets but has no observations (prom-client renders
        // an empty histogram family in that state too).
        families.push(family_header(
            &format!("{prefix}nodejs_gc_duration_seconds"),
            "Garbage collection duration by kind, one of major, minor, incremental or weakcb.",
            "histogram",
        ));

        families
    }
}

/// The complete bounded metrics registry.
#[derive(Clone)]
pub struct Metrics {
    prefix: String,
    enabled: bool,
    defaults: Option<Arc<DefaultCollectors>>,
    pub http_requests: Counter,
    pub http_duration: Histogram,
    pub upstream_requests: Counter,
    pub upstream_duration: Histogram,
    pub tokens: Counter,
    pub cost: Counter,
    pub completions: Counter,
    pub active_streams: Gauge,
    pub active_completions: Gauge,
    pub time_to_first_token: Histogram,
    pub upstream_restarts: Counter,
    pub session_cache: Gauge,
    pub event_stream: Gauge,
    pub event_stream_reconnects: Counter,
    pub event_frames_dropped: Counter,
    pub rate_limit_rejections: Counter,
    pub attachment_omissions: Counter,
    pub session_cache_lookups: Counter,
}

fn counter(prefix: &str, suffix: &str, help: &'static str, labels: &[&'static str]) -> Counter {
    Counter::new(MetricMeta::new(prefix, suffix, help, labels, false))
}

fn gauge(prefix: &str, suffix: &str, help: &'static str, labels: &[&'static str]) -> Gauge {
    Gauge::new(MetricMeta::new(prefix, suffix, help, labels, false))
}

fn histogram(
    prefix: &str,
    suffix: &str,
    help: &'static str,
    labels: &[&'static str],
    buckets: &[f64],
) -> Histogram {
    Histogram::new(
        MetricMeta::new(prefix, suffix, help, labels, false),
        buckets,
    )
}

impl Metrics {
    /// Create the registry with the default `opencode_api_` prefix.
    pub fn new(enabled: bool) -> Self {
        Self::with_prefix(enabled, DEFAULT_PREFIX)
    }

    /// Create the registry with a custom prefix.
    pub fn with_prefix(enabled: bool, prefix: impl Into<String>) -> Self {
        let prefix = prefix.into();
        let prefix_for_names = prefix.clone();
        let p = prefix_for_names.as_str();
        let defaults = enabled.then(|| Arc::new(DefaultCollectors::new(p)));
        Self {
            prefix,
            enabled,
            defaults,
            http_requests: counter(
                p,
                "http_requests_total",
                "Total HTTP requests handled by the gateway.",
                &["method", "route", "status"],
            ),
            http_duration: histogram(
                p,
                "http_request_duration_seconds",
                "HTTP request latency in seconds.",
                &["method", "route", "status"],
                &[
                    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
                    600.0,
                ],
            ),
            upstream_requests: counter(
                p,
                "upstream_requests_total",
                "Requests issued to the OpenCode upstream API.",
                &["operation", "outcome"],
            ),
            upstream_duration: histogram(
                p,
                "upstream_request_duration_seconds",
                "Latency of OpenCode upstream API calls.",
                &["operation"],
                &[
                    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
                ],
            ),
            tokens: counter(
                p,
                "tokens_total",
                "Model tokens reported by the upstream provider.",
                &["model", "direction"],
            ),
            cost: counter(
                p,
                "cost_total",
                "Model spend reported by the upstream provider, summed by model.",
                &["model"],
            ),
            completions: Counter::new(MetricMeta::new(
                p,
                "completions_total",
                "Completed chat/completion requests per public surface.",
                &[
                    "surface",
                    "model",
                    "stream",
                    "finish_reason",
                    "error_code",
                ],
                true,
            )),
            active_streams: gauge(
                p,
                "active_streams",
                "Number of in-flight streaming responses.",
                &["surface"],
            ),
            active_completions: gauge(
                p,
                "active_completions",
                "In-flight completion turns by surface and stream mode.",
                &["surface", "stream"],
            ),
            time_to_first_token: histogram(
                p,
                "time_to_first_token_seconds",
                "Seconds from completion admission to the first visible content event.",
                &["surface", "model", "stream"],
                &[
                    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
                ],
            ),
            upstream_restarts: counter(
                p,
                "upstream_restarts_total",
                "Upstream server (re)starts by reason: initial, stale, invalidated or restart.",
                &["reason"],
            ),
            session_cache: gauge(
                p,
                "session_cache_entries",
                "Entries currently held in the sticky session cache.",
                &["state"],
            ),
            event_stream: gauge(
                p,
                "event_stream_connected",
                "1 while the upstream event stream is connected, 0 otherwise.",
                &[],
            ),
            event_stream_reconnects: counter(
                p,
                "event_stream_reconnects_total",
                "Upstream event-stream reconnects by trigger: idle, ended or rejected.",
                &["reason"],
            ),
            event_frames_dropped: counter(
                p,
                "event_frames_dropped_total",
                "Upstream event frames the hub could not deliver, by reason: no_session, no_subscriber, malformed or stale.",
                &["reason"],
            ),
            rate_limit_rejections: counter(
                p,
                "rate_limit_rejections_total",
                "Requests rejected by the in-process rate limiter, by bucket scope.",
                &["scope"],
            ),
            attachment_omissions: counter(
                p,
                "attachment_omissions_total",
                "Attachments omitted by the request media budget, by reason: count or bytes.",
                &["reason"],
            ),
            session_cache_lookups: counter(
                p,
                "session_cache_lookups_total",
                "Sticky-session acquire decisions, by the store's own reason.",
                &["result"],
            ),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Prometheus text exposition content type.
    pub fn content_type() -> &'static str {
        CONTENT_TYPE
    }

    /// Render every metric family in prom-client-compatible text format.
    ///
    /// When metrics are enabled, the default `process_*`/`nodejs_*` families
    /// come first, in the same order `collectDefaultMetrics({ prefix })`
    /// registers them in Node, followed by the application families.
    pub fn render(&self) -> String {
        let mut families = Vec::with_capacity(18 + 31);
        if let Some(defaults) = &self.defaults {
            families.extend(defaults.render_families());
        }
        families.extend([
            self.http_requests.render_family(),
            self.http_duration.render_family(),
            self.upstream_requests.render_family(),
            self.upstream_duration.render_family(),
            self.tokens.render_family(),
            self.cost.render_family(),
            self.completions.render_family(),
            self.active_streams.render_family(),
            self.active_completions.render_family(),
            self.time_to_first_token.render_family(),
            self.upstream_restarts.render_family(),
            self.session_cache.render_family(),
            self.event_stream.render_family(),
            self.event_stream_reconnects.render_family(),
            self.event_frames_dropped.render_family(),
            self.rate_limit_rejections.render_family(),
            self.attachment_omissions.render_family(),
            self.session_cache_lookups.render_family(),
        ]);
        format!("{}\n", families.join("\n\n"))
    }
}

/// Create the metrics registry.
pub fn create_metrics(enabled: bool) -> Metrics {
    Metrics::new(enabled)
}
