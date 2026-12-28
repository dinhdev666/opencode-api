//! Shared reqwest TLS configuration for the OpenCode upstream.
//!
//! Reqwest's `rustls` feature verifies servers against native platform roots by
//! default. Node's `fetch` additionally trusts the PEM bundle named by
//! `NODE_EXTRA_CA_CERTS`; [`apply_env_tls`] merges that bundle into the same
//! native-root verifier so the supervisor probe and the upstream HTTP client
//! trust the same certificates. `NODE_TLS_REJECT_UNAUTHORIZED` is deliberately
//! not emulated.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use reqwest::{Certificate, ClientBuilder};

/// Environment variable naming an additional PEM trust bundle.
pub const NODE_EXTRA_CA_CERTS_ENV: &str = "NODE_EXTRA_CA_CERTS";

/// Failure reading or parsing an extra PEM trust bundle.
#[derive(Debug)]
pub enum TlsConfigError {
    /// The file named by `NODE_EXTRA_CA_CERTS` (or the explicit path) could
    /// not be read.
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The file was read but is not a usable PEM certificate bundle.
    Parse {
        path: PathBuf,
        source: reqwest::Error,
    },
    /// The file contained no certificates at all.
    Empty { path: PathBuf },
}

impl TlsConfigError {
    /// Path of the bundle that failed to load.
    pub fn path(&self) -> &Path {
        match self {
            Self::Read { path, .. } | Self::Parse { path, .. } | Self::Empty { path } => path,
        }
    }
}

impl fmt::Display for TlsConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { path, source } => {
                write!(formatter, "could not read {}: {source}", path.display())
            }
            Self::Parse { path, source } => {
                write!(formatter, "could not parse {}: {source}", path.display())
            }
            Self::Empty { path } => {
                write!(formatter, "{} contained no certificates", path.display())
            }
        }
    }
}

impl std::error::Error for TlsConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { source, .. } => Some(source),
            Self::Parse { source, .. } => Some(source),
            Self::Empty { .. } => None,
        }
    }
}

/// Path from `NODE_EXTRA_CA_CERTS`, when set and non-empty.
pub fn extra_ca_certs_path() -> Option<PathBuf> {
    std::env::var_os(NODE_EXTRA_CA_CERTS_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Load every certificate in a PEM bundle as reqwest root certificates.
pub fn load_extra_ca_certs(path: &Path) -> Result<Vec<Certificate>, TlsConfigError> {
    let pem = std::fs::read(path).map_err(|source| TlsConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let certificates =
        Certificate::from_pem_bundle(&pem).map_err(|source| TlsConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    if certificates.is_empty() {
        return Err(TlsConfigError::Empty {
            path: path.to_path_buf(),
        });
    }
    Ok(certificates)
}

type ExtraCaCache = Mutex<HashMap<PathBuf, Arc<Vec<Certificate>>>>;

fn extra_ca_cache() -> &'static ExtraCaCache {
    static CACHE: OnceLock<ExtraCaCache> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn cached_load<T, E>(
    cache: &Mutex<HashMap<PathBuf, Arc<T>>>,
    path: &Path,
    load: impl FnOnce(&Path) -> Result<T, E>,
) -> Result<Arc<T>, E> {
    let mut entries = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(cached) = entries.get(path) {
        return Ok(cached.clone());
    }
    let value = Arc::new(load(path)?);
    entries.insert(path.to_path_buf(), value.clone());
    Ok(value)
}

fn cached_extra_ca_certs(path: &Path) -> Result<Arc<Vec<Certificate>>, TlsConfigError> {
    cached_load(extra_ca_cache(), path, load_extra_ca_certs)
}

/// Merge extra PEM roots from an explicit path into a reqwest builder.
///
/// Native platform roots stay enabled: reqwest's rustls backend adds the
/// supplied certificates to its platform verifier. `None` leaves the builder
/// untouched. Parsed bundles are cached per path for the process lifetime, so
/// repeated client builds do not re-read or re-parse the same file.
pub fn apply_tls(
    builder: ClientBuilder,
    extra_ca_certs: Option<&Path>,
) -> Result<ClientBuilder, TlsConfigError> {
    let Some(path) = extra_ca_certs else {
        return Ok(builder);
    };
    let certificates = cached_extra_ca_certs(path)?;
    Ok(builder.tls_certs_merge(certificates.iter().cloned()))
}

/// Merge the live `NODE_EXTRA_CA_CERTS` bundle into a reqwest builder.
///
/// Returns the builder and, when the bundle could not be loaded, the ignored
/// error so callers can warn while keeping native roots, matching Node's
/// warning-and-continue behaviour for an unusable extra CA file.
pub fn apply_env_tls(builder: ClientBuilder) -> (ClientBuilder, Option<TlsConfigError>) {
    let Some(path) = extra_ca_certs_path() else {
        return (builder, None);
    };
    match cached_extra_ca_certs(&path) {
        Ok(certificates) => (builder.tls_certs_merge(certificates.iter().cloned()), None),
        Err(error) => (builder, Some(error)),
    }
}

/// Build a client whose roots are the native platform roots plus
/// `NODE_EXTRA_CA_CERTS`, returning any ignored extra-CA error for logging.
pub fn build_client(
    builder: ClientBuilder,
) -> Result<(reqwest::Client, Option<TlsConfigError>), reqwest::Error> {
    let (builder, ignored) = apply_env_tls(builder);
    Ok((builder.build()?, ignored))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn cached_bundles_are_loaded_once_per_path() {
        let cache: Mutex<HashMap<PathBuf, Arc<usize>>> = Mutex::new(HashMap::new());
        let path = Path::new("/virtual/extra-ca.pem");
        let calls = std::cell::Cell::new(0);
        let first = cached_load(&cache, path, |requested| {
            assert_eq!(requested, path);
            calls.set(calls.get() + 1);
            Ok::<_, &'static str>(7)
        })
        .expect("first load");
        let second = cached_load(&cache, path, |_| -> Result<usize, &'static str> {
            panic!("cached bundle must not be reloaded");
        })
        .expect("cached load");
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(*second, 7);
        assert_eq!(calls.get(), 1);

        let other_path = Path::new("/virtual/other-ca.pem");
        let other =
            cached_load(&cache, other_path, |_| Ok::<_, &'static str>(9)).expect("other path");
        assert_eq!(*other, 9);
        assert!(!Arc::ptr_eq(&first, &other));
    }

    #[test]
    fn failed_bundle_loads_are_not_cached() {
        let cache: Mutex<HashMap<PathBuf, Arc<usize>>> = Mutex::new(HashMap::new());
        let path = Path::new("/virtual/missing-ca.pem");
        let failed = cached_load(&cache, path, |_| Err::<usize, &'static str>("missing"));
        assert!(failed.is_err());
        let retried =
            cached_load(&cache, path, |_| Ok::<_, &'static str>(11)).expect("retry after failure");
        assert_eq!(*retried, 11);
    }
}
