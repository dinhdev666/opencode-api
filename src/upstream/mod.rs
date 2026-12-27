//! Upstream OpenCode server discovery, supervision and (in later tasks) HTTP
//! client, event hub, model registry and completion orchestration.

pub mod discovery;
pub mod process;

pub use discovery::{
    find_opencode_binary, is_process_alive, read_service_descriptor, service_descriptor_paths,
    DiscoveryContext, Platform, ServiceDescriptor,
};
pub use process::{
    basic_auth_header, display_upstream_url, probe_endpoint, redact_upstream_secret, DiscoverFn,
    DiscoverFuture, EndpointSource, FindBinaryFn, OutputTail, ProbeFn, ProbeFuture, ProbeResult,
    StderrTail, UpstreamControl, UpstreamEndpoint, UpstreamProcess, UpstreamProcessOptions,
    UpstreamStatus, MAX_LOG_PARTIAL_LINE_CHARS, PROBE_TIMEOUT_MS, START_BACKOFF_BASE_MS,
    START_BACKOFF_MAX_MS, STDERR_TAIL_LINES,
};
