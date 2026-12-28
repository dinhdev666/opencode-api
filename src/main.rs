//! Process entry point for the OpenCode API gateway.
//!
//! No arguments boots the gateway (`.env` loading, configuration, startup
//! notes, logger, media logger, upstream warm-up, signal handlers before
//! warm-up, serving and bounded graceful shutdown). `setup [--random] [--force]`
//! creates or rotates `.env` with owner-only writes. `healthcheck` is the
//! container readiness probe: it reads `PORT` with the same rules as the
//! gateway and exits 0 when `GET /ready` answers 2xx.

use std::io::Read;
#[cfg(unix)]
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use opencode_api::config::{
    auth_required, ensure_data_dirs, load_config, short_credential_warnings, Config,
    DEFAULT_API_KEY,
};
use opencode_api::context::AppContext;
use opencode_api::http::shutdown::{shutdown, ShutdownDeps};
use opencode_api::logger::{LogFields, Logger};
use opencode_api::media::resolve::set_media_logger;
use opencode_api::metrics::Metrics;
use opencode_api::server::{build_server, serve};
use opencode_api::startup::{
    default_api_key_note, default_key_exposure_warning, metrics_public_warning,
    private_media_url_warning, trust_proxy_warning,
};
use opencode_api::version::{SERVICE_NAME, VERSION};
use regex::Regex;
use serde_json::json;

const USAGE: &str = "Usage: opencode-api [setup [--random] [--force] | healthcheck | doctor | openapi | --help | --version]";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        let code = run_gateway().await;
        exit(code);
    }
    match args[0].as_str() {
        "setup" => exit(run_setup(&args[1..])),
        "healthcheck" => exit(run_healthcheck().await),
        "openapi" => exit(run_openapi()),
        "doctor" => exit(run_doctor().await),
        "--help" | "-h" | "help" => {
            println!("{USAGE}");
            exit(0);
        }
        "--version" | "-V" => {
            println!("{SERVICE_NAME} {VERSION}");
            exit(0);
        }
        _ => {
            eprintln!("Unknown option(s): {}", args.join(", "));
            eprintln!("{USAGE}");
            exit(2);
        }
    }
}

// -------------------------------------------------------------------- gateway ---

/// Normalise `PORT` exactly as `load_config` does: trim, require a strict
/// decimal integer, clamp to 1-65535 and fall back to 20123 otherwise.
fn normalize_healthcheck_port(raw: Option<&str>) -> u16 {
    let Some(value) = raw.map(str::trim) else {
        return 20_123;
    };
    if value.is_empty() {
        return 20_123;
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return 20_123;
    }
    match value.parse::<i128>() {
        Ok(port) => port.clamp(1, 65_535) as u16,
        Err(_) if value.starts_with('-') => 1,
        Err(_) => 65_535,
    }
}

async fn run_healthcheck() -> i32 {
    let port = normalize_healthcheck_port(std::env::var("PORT").ok().as_deref());
    if opencode_api::upstream::health::probe_local_ready(port, std::time::Duration::from_secs(4))
        .await
    {
        0
    } else {
        1
    }
}

fn run_openapi() -> i32 {
    print!("{}", opencode_api::openapi::document_pretty());
    0
}

async fn run_doctor() -> i32 {
    let config = match load_config() {
        Ok(config) => config,
        Err(error) => {
            println!("config: fail: {error}");
            return 1;
        }
    };
    println!("config: ok");
    let mut ok = true;
    if let Err(error) = ensure_data_dirs(&config) {
        println!("paths: fail: {error}");
        ok = false;
    } else {
        for directory in [&config.data_dir, &config.workdir] {
            let probe = directory.join(format!(".doctor-write-{}", std::process::id()));
            let result = (|| -> std::io::Result<()> {
                use std::io::Write as _;
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&probe)?;
                file.write_all(b"probe")?;
                file.sync_all()?;
                drop(file);
                std::fs::remove_file(&probe)
            })();
            match result {
                Ok(()) => println!("paths: ok: {}", directory.display()),
                Err(error) => {
                    println!("paths: fail: {}: {error}", directory.display());
                    ok = false;
                }
            }
        }
    }
    if let Some(path) = std::env::var_os("NODE_EXTRA_CA_CERTS") {
        match opencode_api::upstream::tls::load_extra_ca_certs(Path::new(&path)) {
            Ok(_) => println!("tls: ok: {}", Path::new(&path).display()),
            Err(error) => {
                println!("tls: fail: {error}");
                ok = false;
            }
        }
    } else {
        println!("tls: ok: system roots");
    }
    if config.upstream_url.is_some() {
        println!("upstream: configured explicitly (not contacted by doctor)");
        println!("cli: skipped: OPENCODE_SERVER_URL is set");
    } else {
        let context = opencode_api::upstream::discovery::DiscoveryContext::from_process();
        match context.find_opencode_binary(config.upstream_bin.as_deref()) {
            Some(path) => println!("cli: ok: {}", path.display()),
            None => {
                println!("cli: fail: OpenCode CLI executable not found (set OPENCODE_BIN)");
                ok = false;
            }
        }
    }
    if ok {
        0
    } else {
        1
    }
}

async fn run_gateway() -> i32 {
    // Anchor uptime at process start, like Node's `process.uptime()`.
    let _ = opencode_api::routes::health::uptime_seconds();
    let config = match load_config() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("opencode-api failed to start: {error}");
            return 1;
        }
    };
    if let Err(error) = ensure_data_dirs(&config) {
        eprintln!("opencode-api failed to start: {error}");
        return 1;
    }

    let log = Logger::new(&config);
    // Media failures report a fixed message class to the caller; the transport
    // detail is logged through this hook instead.
    set_media_logger(Some(Arc::new(log.clone())));

    log_startup_notes(&config, &log);

    let metrics = Metrics::new(config.metrics_enabled);
    let ctx = AppContext::new(config.clone(), log.clone(), metrics);
    let app = build_server(ctx.clone());

    // Signals are registered before the upstream warm-up spawns the child: a
    // signal during a slow cold start must stop the child it spawned instead of
    // orphaning it.
    let (signal_tx, mut signal_rx) = tokio::sync::mpsc::channel::<&'static str>(4);
    install_signal_handlers(signal_tx, log.clone());

    // Warm the upstream connection and model catalog without blocking startup.
    let warmup_ctx = ctx.clone();
    let warmup_log = log.clone();
    tokio::spawn(async move {
        warmup_ctx.events.start();
        match warmup_ctx.models.catalog(false).await {
            Ok(catalog) => {
                let agents: Vec<String> = catalog
                    .agents
                    .iter()
                    .map(|agent| agent.id.clone())
                    .collect();
                warmup_log.info(
                    LogFields::new()
                        .unsigned("models", catalog.models.len() as u64)
                        .field("agents", json!(agents)),
                    "OpenCode upstream ready",
                );
            }
            Err(error) => {
                warmup_log.warn(
                    LogFields::new().string("err", error.message),
                    "OpenCode upstream is not available yet; the gateway will retry on demand",
                );
            }
        }
    });

    let listener = match tokio::net::TcpListener::bind((config.host.as_str(), config.port)).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("opencode-api failed to start: {error}");
            return 1;
        }
    };
    let url = format!("http://{}:{}", config.host, config.port);
    log.info(LogFields::new(), &format!("Server listening at {url}"));
    let server = serve(listener, app).await;

    log.info(
        LogFields::new()
            .string("version", VERSION)
            .string("url", url)
            .string("workdir", config.workdir.to_string_lossy().into_owned())
            .string("agent", config.agent.clone())
            .boolean(
                "authRequired",
                auth_required(&config) && !config.api_keys.is_empty(),
            ),
        "opencode-api listening",
    );

    let signal = signal_rx.recv().await.unwrap_or("SIGTERM");
    log.info(
        LogFields::new().string("signal", signal),
        "received shutdown signal",
    );

    let deps = ShutdownDeps::from_context(&ctx);
    shutdown(&deps, &server, config.drain_ms).await;
    0
}

fn log_startup_notes(config: &Config, log: &Logger) {
    // The published default key on a network-reachable bind is reported loudly
    // (error log + stderr) but never fatal: a container started with no
    // environment must come up and serve.
    let default_key_exposure = default_key_exposure_warning(config);
    if let Some(warning) = default_key_exposure {
        let exposed_tier = if config.using_default_api_key {
            "OPENCODE_API_KEYS"
        } else if config
            .admin_api_keys
            .iter()
            .any(|key| key == DEFAULT_API_KEY)
        {
            "OPENCODE_ADMIN_API_KEYS"
        } else {
            "OPENCODE_METRICS_TOKEN"
        };
        log.error(
            LogFields::new()
                .string("host", config.host.clone())
                .boolean("usingDefaultApiKey", config.using_default_api_key)
                .string("exposedTier", exposed_tier),
            "the published default API key is accepted on a network-reachable host",
        );
        eprintln!("\n{warning}\n");
    } else if config.using_default_api_key {
        log.warn(
            LogFields::new().boolean("usingDefaultApiKey", true),
            "using the built-in default API key",
        );
        let root = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        eprintln!("\n{}\n", default_api_key_note(root));
    }

    for warning in short_credential_warnings(config) {
        // Tier and length only: the credential value never reaches the log.
        let tier = warning.tier.as_str();
        log.warn(
            LogFields::new()
                .string("tier", tier)
                .unsigned("length", warning.length as u64),
            &format!(
                "a configured {tier} credential is shorter than 16 characters; use a longer random secret"
            ),
        );
    }

    if let Some(warning) = private_media_url_warning(config) {
        log.error(
            LogFields::new()
                .string("host", config.host.clone())
                .boolean("allowPrivateMediaUrls", true),
            "remote media may target private addresses",
        );
        eprintln!("\n{warning}\n");
    }

    if let Some(warning) = metrics_public_warning(config) {
        log.error(
            LogFields::new()
                .string("host", config.host.clone())
                .boolean("metricsPublic", true),
            "the metrics endpoint is anonymous on a reachable host",
        );
        eprintln!("\n{warning}\n");
    }

    if let Some(warning) = trust_proxy_warning(config) {
        log.error(
            LogFields::new().string("host", config.host.clone()).field(
                "trustProxy",
                serde_json::to_value(&config.trust_proxy).unwrap_or(serde_json::Value::Null),
            ),
            "trusted proxy headers are caller-controlled",
        );
        eprintln!("\n{warning}\n");
    }
}

fn install_signal_handlers(tx: tokio::sync::mpsc::Sender<&'static str>, log: Logger) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigint = signal(SignalKind::interrupt()).ok();
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sighup = signal(SignalKind::hangup()).ok();
        tokio::spawn(async move {
            let mut first = true;
            loop {
                let name = tokio::select! {
                    _ = async {
                        match sigint.as_mut() {
                            Some(signal) => { signal.recv().await; }
                            None => std::future::pending::<()>().await,
                        }
                    } => "SIGINT",
                    _ = async {
                        match sigterm.as_mut() {
                            Some(signal) => { signal.recv().await; }
                            None => std::future::pending::<()>().await,
                        }
                    } => "SIGTERM",
                    _ = async {
                        match sighup.as_mut() {
                            Some(signal) => { signal.recv().await; }
                            None => std::future::pending::<()>().await,
                        }
                    } => "SIGHUP",
                };
                if !first {
                    log.warn(
                        LogFields::new().string("signal", name),
                        "second shutdown signal received; exiting now",
                    );
                    exit(1);
                }
                first = false;
                if tx.send(name).await.is_err() {
                    break;
                }
            }
        });
    }
    #[cfg(not(unix))]
    {
        let _ = log;
        tokio::spawn(async move {
            let mut first = true;
            loop {
                if tokio::signal::ctrl_c().await.is_err() {
                    break;
                }
                if !first {
                    exit(1);
                }
                first = false;
                if tx.send("SIGINT").await.is_err() {
                    break;
                }
            }
        });
    }
}

// ---------------------------------------------------------------------- setup ---

fn env_line_regex() -> &'static Regex {
    static LINE: OnceLock<Regex> = OnceLock::new();
    LINE.get_or_init(|| {
        Regex::new(
            r##"(?m)^\s*(?:export\s+)?([A-Za-z0-9_.-]+)(?:\s*=\s*?|:\s+?)(\s*'(?:\\'|[^'])*'|\s*"(?:\\"|[^"])*"|\s*`(?:\\`|[^`])*`|[^#\r\n]+)?\s*(?:#.*)?$"##,
        )
        .expect("valid dotenv line regex")
    })
}

fn parse_env(source: &str) -> Vec<(String, String)> {
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let normalised = source.replace("\r\n", "\n").replace('\r', "\n");
    let mut parsed: Vec<(String, String)> = Vec::new();
    for captures in env_line_regex().captures_iter(&normalised) {
        let Some(key) = captures.get(1) else {
            continue;
        };
        let raw_value = captures.get(2).map(|value| value.as_str()).unwrap_or("");
        let trimmed = raw_value.trim();
        let maybe_quote = trimmed.chars().next();
        let mut value = trimmed.to_string();
        if let Some(first) = maybe_quote {
            if matches!(first, '\'' | '"' | '`')
                && trimmed.len() >= first.len_utf8() * 2
                && trimmed.ends_with(first)
            {
                value = trimmed[first.len_utf8()..trimmed.len() - first.len_utf8()].to_string();
            }
        }
        if maybe_quote == Some('"') {
            value = value.replace("\\n", "\n").replace("\\r", "\r");
        }
        let key = key.as_str().to_string();
        if let Some(existing) = parsed.iter_mut().find(|(name, _)| *name == key) {
            existing.1 = value;
        } else {
            parsed.push((key, value));
        }
    }
    parsed
}

fn env_value<'a>(parsed: &'a [(String, String)], name: &str) -> Option<&'a str> {
    parsed
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn key_line_regex() -> &'static Regex {
    static LINE: OnceLock<Regex> = OnceLock::new();
    LINE.get_or_init(|| {
        Regex::new(
            r"(?m)^([ \t]*(?:export[ \t]+)?OPENCODE_API_KEYS?[ \t]*(?:=[ \t]*|:[ \t]+))(.*)$",
        )
        .expect("valid key line regex")
    })
}

fn random_key() -> String {
    let mut bytes = [0u8; 32];
    let mut filled = false;
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        filled = file.read_exact(&mut bytes).is_ok();
    }
    if !filled {
        bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    }
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn write_private(path: &Path, content: &str) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(content.as_bytes())?;
        file.flush()?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, content)
    }
}

fn run_setup(args: &[String]) -> i32 {
    let known = ["--random", "--force"];
    let unknown: Vec<&str> = args
        .iter()
        .map(String::as_str)
        .filter(|arg| !known.contains(arg))
        .collect();
    if !unknown.is_empty() {
        eprintln!("Unknown option(s): {}", unknown.join(", "));
        eprintln!("Usage: opencode-api setup [--random] [--force]");
        return 2;
    }
    let use_random = args.iter().any(|arg| arg == "--random");
    let force = args.iter().any(|arg| arg == "--force");

    let project_root = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let env_path = project_root.join(".env");
    let example_path = project_root.join(".env.example");
    if !example_path.exists() {
        eprintln!(
            "Cannot find {}. Run this script from the project directory.",
            example_path.display()
        );
        return 1;
    }
    let existing = if env_path.exists() {
        match std::fs::read_to_string(&env_path) {
            Ok(content) => Some(content),
            Err(error) => {
                eprintln!("Cannot read {}: {error}", env_path.display());
                return 1;
            }
        }
    } else {
        None
    };
    let parsed = existing.as_deref().map(parse_env).unwrap_or_default();
    let configured_names: Vec<&str> = ["OPENCODE_API_KEYS", "OPENCODE_API_KEY"]
        .iter()
        .copied()
        .filter(|name| {
            env_value(&parsed, name)
                .map(|value| !value.trim().is_empty())
                .unwrap_or(false)
        })
        .collect();
    let is_default = configured_names.iter().all(|name| {
        env_value(&parsed, name)
            .map(|value| value.trim() == DEFAULT_API_KEY)
            .unwrap_or(false)
    });
    if existing.is_some() && !is_default && !force {
        println!(
            ".env already exists at {} with a custom {} value.",
            env_path.display(),
            configured_names.join(" / ")
        );
        println!("Leaving it untouched. Use `opencode-api setup --random --force` to replace it.");
        return 0;
    }
    if existing.is_some() && !is_default && force && !use_random {
        eprintln!(
            ".env already exists at {} with a custom {} value; refusing to downgrade it to the published default key.",
            env_path.display(),
            configured_names.join(" / ")
        );
        eprintln!("Use `opencode-api setup --random --force` to rotate it to a strong random key.");
        return 2;
    }

    let key = if use_random {
        random_key()
    } else {
        DEFAULT_API_KEY.to_string()
    };
    let template = match &existing {
        Some(content) => content.clone(),
        None => match std::fs::read_to_string(&example_path) {
            Ok(content) => content,
            Err(error) => {
                eprintln!("Cannot read {}: {error}", example_path.display());
                return 1;
            }
        },
    };
    let pattern = key_line_regex();
    if pattern.is_match(&template) {
        let rewritten = pattern
            .replace_all(&template, |captures: &regex::Captures<'_>| {
                format!("{}{key}", &captures[1])
            })
            .into_owned();
        if let Err(error) = write_private(&env_path, &rewritten) {
            eprintln!("Cannot write {}: {error}", env_path.display());
            return 1;
        }
        println!("Wrote {}", env_path.display());
    } else {
        let separator = if template.is_empty() || template.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        let content = format!("{template}{separator}OPENCODE_API_KEYS={key}\n");
        if let Err(error) = write_private(&env_path, &content) {
            eprintln!("Cannot write {}: {error}", env_path.display());
            return 1;
        }
        println!("Wrote {} (appended OPENCODE_API_KEYS).", env_path.display());
    }
    println!();
    println!("API key: {key}");
    if !use_random {
        println!("That is the built-in development key — fine on localhost, replace it before exposing the port.");
        println!("For a strong random key instead:  opencode-api setup --random --force");
    }
    println!();
    println!("Start the gateway with:  cargo run --release");
    println!("Then call it with:       Authorization: Bearer {key}");
    0
}

#[cfg(test)]
mod healthcheck_port_tests {
    use super::normalize_healthcheck_port;

    #[test]
    fn normalizes_port_like_the_gateway_config() {
        assert_eq!(normalize_healthcheck_port(None), 20_123);
        assert_eq!(normalize_healthcheck_port(Some("")), 20_123);
        assert_eq!(normalize_healthcheck_port(Some("abc")), 20_123);
        assert_eq!(normalize_healthcheck_port(Some("9000.5")), 20_123);
        assert_eq!(normalize_healthcheck_port(Some(" 8080 ")), 8080);
        assert_eq!(normalize_healthcheck_port(Some("0")), 1);
        assert_eq!(normalize_healthcheck_port(Some("70000")), 65_535);
        assert_eq!(normalize_healthcheck_port(Some("-5")), 1);
        assert_eq!(
            normalize_healthcheck_port(Some("999999999999999999999999999999")),
            65_535
        );
    }
}
