//! Operator-facing startup notes.
//!
//! Port of `src/startup.ts`. The functions are free of side effects so tests can
//! assert what an operator is told without booting the gateway or loading
//! `.env`.

use std::net::{IpAddr, Ipv6Addr};
use std::path::Path;

use crate::config::{Config, TrustProxy, DEFAULT_API_KEY};

/// Note printed when the gateway accepts the published development key.
pub fn default_api_key_note(project_root: impl AsRef<Path>) -> String {
    let env_path = project_root.as_ref().join(".env");
    format!(
        "Using the built-in default API key \"{DEFAULT_API_KEY}\": it is accepted because OPENCODE_API_KEYS is unset or lists it explicitly.\nThat key is public knowledge (it ships with the project), so replace it in {} before exposing this port to anything but localhost.\nSet OPENCODE_ALLOW_NO_AUTH=true to disable authentication entirely on a trusted host.",
        env_path.display()
    )
}

/// True when `host` binds the loopback interface only.
///
/// `127.0.0.0/8`, `::1`, the IPv4-mapped `::ffff:127.0.0.0/104` range and the
/// literal name `localhost` are accepted in every valid spelling; every other
/// form stays non-loopback (fail-closed).
pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim().to_lowercase();
    let without_leading = trimmed.strip_prefix('[').unwrap_or(&trimmed);
    let normalised = without_leading.strip_suffix(']').unwrap_or(without_leading);
    if normalised == "localhost" {
        return true;
    }
    match normalised.parse::<IpAddr>() {
        Ok(IpAddr::V4(address)) => address.octets()[0] == 127,
        Ok(IpAddr::V6(address)) => {
            address == Ipv6Addr::LOCALHOST
                || address
                    .to_ipv4_mapped()
                    .map(|mapped| mapped.octets()[0] == 127)
                    .unwrap_or(false)
        }
        Err(_) => false,
    }
}

/// Advisory note for a network-reachable bind that accepts the published
/// default API key on any credential tier. Never fatal.
pub fn default_key_exposure_warning(config: &Config) -> Option<String> {
    let exposed_tier = if config.using_default_api_key {
        Some("OPENCODE_API_KEYS")
    } else if config
        .admin_api_keys
        .iter()
        .any(|key| key == DEFAULT_API_KEY)
    {
        Some("OPENCODE_ADMIN_API_KEYS")
    } else if config.metrics_token.as_deref() == Some(DEFAULT_API_KEY) {
        Some("OPENCODE_METRICS_TOKEN")
    } else {
        None
    };
    let exposed_tier = exposed_tier?;
    if config.allow_no_auth || is_loopback_host(&config.host) {
        return None;
    }
    Some(format!(
        "WARNING: HOST={} is reachable from the network and the gateway accepts the built-in default API key \"{DEFAULT_API_KEY}\", which is published with the project (configured through {exposed_tier}).\nAnyone who can reach that port can use every model and drive the OpenCode agent inside OPENCODE_WORKDIR.\nThe gateway starts anyway. Set OPENCODE_API_KEYS to a secret value (see .env.example) to close the surface, bind HOST=127.0.0.1 and put a proxy in front of it, or set OPENCODE_ALLOW_NO_AUTH=true to state that authentication is off on purpose.",
        config.host
    ))
}

/// Warning printed when remote media may target private addresses on a
/// network-reachable host.
pub fn private_media_url_warning(config: &Config) -> Option<String> {
    if !config.allow_private_media_urls || is_loopback_host(&config.host) {
        return None;
    }
    Some(format!(
        "OPENCODE_ALLOW_PRIVATE_MEDIA_URLS is enabled while HOST={}, which is reachable from the network.\nAny authenticated caller can make the gateway fetch loopback, private-range and cloud-metadata URLs (SSRF against the host network).\nSet OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=false unless every media URL source is trusted.",
        config.host
    ))
}

/// Warning printed when `/metrics` is anonymous on a network-reachable host.
pub fn metrics_public_warning(config: &Config) -> Option<String> {
    if !config.metrics_enabled
        || !config.metrics_public
        || config.metrics_token.is_some()
        || is_loopback_host(&config.host)
    {
        return None;
    }
    Some(format!(
        "OPENCODE_METRICS_PUBLIC is enabled while HOST={}, which is reachable from the network, and no OPENCODE_METRICS_TOKEN is configured.\nAnonymous callers can read model names, route traffic and token volumes, the session-cache size and the instance id from GET /metrics.\nSet OPENCODE_METRICS_TOKEN (or bind HOST=127.0.0.1) unless the endpoint really is public.",
        config.host
    ))
}

/// Warning printed when `OPENCODE_TRUST_PROXY` lets a caller pick `request.ip`
/// on a network-reachable host.
pub fn trust_proxy_warning(config: &Config) -> Option<String> {
    if is_loopback_host(&config.host) {
        return None;
    }
    let form = match &config.trust_proxy {
        TrustProxy::True => "true (every hop)",
        TrustProxy::Hops(hops) if *hops > 0 => return trust_proxy_hop_warning(config, *hops),
        _ => return None,
    };
    Some(format!(
        "OPENCODE_TRUST_PROXY is {form} while HOST={}, which is reachable from the network.\nA caller that connects directly can prepend its own x-forwarded-for entry, which then becomes request.ip — the identity the anonymous and failed-auth rate-limit buckets use.\nSet OPENCODE_TRUST_PROXY to the IP/CIDR list of your proxies (for example 10.0.0.0/8) so an address is only resolved through a declared proxy.",
        config.host
    ))
}

fn trust_proxy_hop_warning(config: &Config, hops: u64) -> Option<String> {
    Some(format!(
        "OPENCODE_TRUST_PROXY is a hop count of {hops} while HOST={}, which is reachable from the network.\nA caller that connects directly can prepend its own x-forwarded-for entry, which then becomes request.ip — the identity the anonymous and failed-auth rate-limit buckets use.\nSet OPENCODE_TRUST_PROXY to the IP/CIDR list of your proxies (for example 10.0.0.0/8) so an address is only resolved through a declared proxy.",
        config.host
    ))
}
