//! Discovery of the OpenCode CLI executable and of a running OpenCode server.
//!
//! Port of `src/upstream/discovery.ts`. Filesystem and environment access is
//! isolated in [`DiscoveryContext`] so tests can drive every platform branch
//! without mutating the process environment or depending on the host machine.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

use serde_json::Value;

/// Descriptor of a background OpenCode server (`service.json`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceDescriptor {
    pub url: String,
    pub password: Option<String>,
    pub pid: Option<u32>,
    pub version: Option<String>,
    pub id: Option<String>,
}

/// Host platform semantics used by discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    /// Linux/macOS: `opencode` names and the executable-bit check.
    Unix,
    /// Windows: `opencode.exe` names, `%APPDATA%` directories and no
    /// executable-bit check.
    Windows,
}

impl Platform {
    /// The platform this binary is running on.
    pub fn current() -> Self {
        if cfg!(windows) {
            Self::Windows
        } else {
            Self::Unix
        }
    }
}

/// Environment and filesystem roots that discovery consults.
///
/// The production entry points build this from the live process; tests build
/// it from explicit maps and temporary directories.
#[derive(Debug, Clone)]
pub struct DiscoveryContext {
    pub env: HashMap<String, String>,
    pub home: PathBuf,
    pub cwd: PathBuf,
    pub platform: Platform,
}

impl DiscoveryContext {
    /// Snapshot the live process environment, home directory and platform.
    pub fn from_process() -> Self {
        // `std::env::vars()` panics when any inherited key or value is not
        // valid Unicode. Lossy conversion keeps startup total on malformed
        // environments while preserving every valid entry.
        let env = env_from_os(std::env::vars_os());
        let platform = Platform::current();
        let home = home_from_env(&env, platform).unwrap_or_else(system_home_dir);
        let cwd = std::env::current_dir().unwrap_or_default();
        Self {
            env,
            home,
            cwd,
            platform,
        }
    }

    /// Candidate executable names, most specific first.
    fn executable_names(&self) -> &'static [&'static str] {
        match self.platform {
            Platform::Windows => &["opencode.exe", "opencode2.exe"],
            Platform::Unix => &["opencode", "opencode2"],
        }
    }

    fn path_separator(&self) -> char {
        match self.platform {
            Platform::Windows => ';',
            Platform::Unix => ':',
        }
    }

    fn is_runnable(&self, candidate: &Path) -> bool {
        let metadata = match std::fs::metadata(candidate) {
            Ok(metadata) => metadata,
            Err(_) => return false,
        };
        if !metadata.is_file() {
            return false;
        }
        if self.platform == Platform::Windows {
            return true;
        }
        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt as _;

            // Match Node's `fs.accessSync(candidate, X_OK)`: ask the kernel
            // whether this process can actually execute the file, including
            // ownership, ACL and mount `noexec` effects, instead of guessing
            // from the mode bits.
            let Ok(path) = CString::new(candidate.as_os_str().as_bytes()) else {
                return false;
            };
            // SAFETY: `path` is a valid NUL-terminated C string for the
            // duration of the call.
            unsafe { libc::access(path.as_ptr(), libc::X_OK) == 0 }
        }
        #[cfg(not(unix))]
        {
            true
        }
    }

    /// Directories that commonly hold a globally installed OpenCode CLI.
    ///
    /// Order is observable: `PATH` is searched first, then these directories
    /// in this exact order.
    pub fn known_install_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = Vec::new();
        match self.platform {
            Platform::Windows => {
                if let Some(app_data) = self.env.get("APPDATA") {
                    let base = PathBuf::from(app_data);
                    dirs.push(
                        base.join("npm")
                            .join("node_modules")
                            .join("@opencode")
                            .join("cli")
                            .join("bin"),
                    );
                    dirs.push(base.join("npm"));
                }
                if let Some(local_app_data) = self.env.get("LOCALAPPDATA") {
                    let base = PathBuf::from(local_app_data);
                    dirs.push(base.join("pnpm"));
                    dirs.push(base.join("Programs").join("opencode"));
                }
            }
            Platform::Unix => {
                dirs.push(PathBuf::from("/usr/local/bin"));
                dirs.push(PathBuf::from("/usr/bin"));
                dirs.push(PathBuf::from("/opt/homebrew/bin"));
                dirs.push(self.home.join(".local").join("bin"));
                dirs.push(self.home.join(".bun").join("bin"));
                dirs.push(self.home.join(".opencode").join("bin"));
            }
        }

        if let Some(pnpm_home) = self.env.get("PNPM_HOME") {
            dirs.push(PathBuf::from(pnpm_home));
        }
        if let Some(nvm_bin) = self.env.get("NVM_BIN") {
            dirs.push(PathBuf::from(nvm_bin));
        }
        if let Some(volta_home) = self.env.get("VOLTA_HOME") {
            dirs.push(PathBuf::from(volta_home).join("bin"));
        }
        dirs.push(self.home.join(".cache").join("opencode").join("bin"));
        dirs
    }

    /// Locate the OpenCode CLI executable.
    ///
    /// Resolution order: explicit path, `PATH` lookup, then well-known global
    /// installation directories.
    pub fn find_opencode_binary(&self, explicit: Option<&str>) -> Option<PathBuf> {
        if let Some(explicit) = explicit.filter(|value| !value.is_empty()) {
            let candidate = Path::new(explicit);
            let resolved = if candidate.is_absolute() {
                normalize_lexical(candidate)
            } else {
                normalize_lexical(&self.cwd.join(candidate))
            };
            return self.is_runnable(&resolved).then_some(resolved);
        }

        let path_value = self.env.get("PATH").map(String::as_str).unwrap_or("");
        let separator = self.path_separator();
        let path_entries = path_value
            .split(separator)
            .filter(|entry| !entry.is_empty());
        for dir in path_entries {
            for name in self.executable_names() {
                let candidate = Path::new(dir).join(name);
                if self.is_runnable(&candidate) {
                    return Some(candidate);
                }
            }
        }

        for dir in self.known_install_dirs() {
            for name in self.executable_names() {
                let candidate = dir.join(name);
                if self.is_runnable(&candidate) {
                    return Some(candidate);
                }
            }
        }
        None
    }

    /// Directories that may hold `service.json` written by a running OpenCode
    /// server.
    pub fn service_descriptor_paths(&self) -> Vec<PathBuf> {
        let state_home = self
            .env
            .get("XDG_STATE_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| self.home.join(".local").join("state"));
        let config_home = self
            .env
            .get("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| self.home.join(".config"));
        vec![
            state_home.join("opencode").join("service.json"),
            config_home.join("opencode").join("service.json"),
        ]
    }

    /// Read the descriptor of a background OpenCode server, if one is present.
    ///
    /// Missing, malformed and url-less descriptors are ignored and the next
    /// candidate path is tried.
    pub fn read_service_descriptor(&self) -> Option<ServiceDescriptor> {
        self.read_service_descriptors().into_iter().next()
    }

    /// Read every valid descriptor in candidate-path order.
    ///
    /// Callers that need a live service can skip a stale descriptor and keep
    /// looking at the next candidate path instead of letting the first
    /// URL-bearing record shadow a later live one.
    pub(crate) fn read_service_descriptors(&self) -> Vec<ServiceDescriptor> {
        let mut descriptors = Vec::new();
        for candidate in self.service_descriptor_paths() {
            let Ok(raw) = std::fs::read_to_string(&candidate) else {
                continue;
            };
            let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            let Some(record) = parsed.as_object() else {
                continue;
            };
            let url = record
                .get("url")
                .and_then(Value::as_str)
                .filter(|url| !url.is_empty());
            let Some(url) = url else {
                continue;
            };
            let password = record
                .get("password")
                .and_then(Value::as_str)
                .map(str::to_string);
            let pid = record.get("pid").and_then(Value::as_f64).and_then(|pid| {
                if pid.is_finite() && (0.0..=f64::from(u32::MAX)).contains(&pid) {
                    Some(pid as u32)
                } else {
                    None
                }
            });
            let version = record
                .get("version")
                .and_then(Value::as_str)
                .map(str::to_string);
            let id = record.get("id").and_then(Value::as_str).map(str::to_string);
            descriptors.push(ServiceDescriptor {
                url: url.to_string(),
                password,
                pid,
                version,
                id,
            });
        }
        descriptors
    }
}

fn env_from_os<I>(vars: I) -> HashMap<String, String>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    vars.into_iter()
        .map(|(key, value)| {
            (
                key.to_string_lossy().into_owned(),
                value.to_string_lossy().into_owned(),
            )
        })
        .collect()
}

/// Locate the OpenCode CLI executable using the live process environment.
pub fn find_opencode_binary(explicit: Option<&str>) -> Option<PathBuf> {
    DiscoveryContext::from_process().find_opencode_binary(explicit)
}

/// Directories that may hold `service.json`, from the live environment.
pub fn service_descriptor_paths() -> Vec<PathBuf> {
    DiscoveryContext::from_process().service_descriptor_paths()
}

/// Read the descriptor of a background OpenCode server, if one is present.
pub fn read_service_descriptor() -> Option<ServiceDescriptor> {
    DiscoveryContext::from_process().read_service_descriptor()
}

/// Normalize `.` and `..` without resolving symlinks, like `path.resolve`.
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

fn home_from_env(env: &HashMap<String, String>, platform: Platform) -> Option<PathBuf> {
    match platform {
        Platform::Windows => env
            .get("USERPROFILE")
            .or_else(|| env.get("HOME"))
            .map(PathBuf::from)
            .or_else(|| match (env.get("HOMEDRIVE"), env.get("HOMEPATH")) {
                (Some(drive), Some(path)) => Some(PathBuf::from(format!("{drive}{path}"))),
                _ => None,
            }),
        Platform::Unix => env.get("HOME").map(PathBuf::from),
    }
}

#[cfg(unix)]
fn system_home_dir() -> PathBuf {
    use std::ffi::CStr;
    use std::os::unix::ffi::OsStrExt as _;

    // SAFETY: `getpwuid` returns either null or a pointer to static storage
    // owned by libc; the returned `pw_dir` is read before any other libc call
    // can overwrite it and is only used to build an owned PathBuf.
    unsafe {
        let passwd = libc::getpwuid(libc::getuid());
        if passwd.is_null() {
            return PathBuf::new();
        }
        let dir = (*passwd).pw_dir;
        if dir.is_null() {
            return PathBuf::new();
        }
        PathBuf::from(std::ffi::OsStr::from_bytes(CStr::from_ptr(dir).to_bytes()))
    }
}

#[cfg(not(unix))]
fn system_home_dir() -> PathBuf {
    PathBuf::new()
}

/// Best-effort check that a PID is still alive.
///
/// `EPERM` means the process exists but belongs to another user, so it counts
/// as alive: treating it as dead made the gateway skip a live discovered
/// service on a shared host and spawn a second server.
#[cfg(unix)]
pub fn is_process_alive(pid: Option<u32>) -> bool {
    let Some(pid) = pid else {
        return false;
    };
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    let result = unsafe { libc::kill(pid, 0) };
    if result == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(windows)]
pub fn is_process_alive(pid: Option<u32>) -> bool {
    use std::ffi::c_void;

    type Handle = *mut c_void;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const STILL_ACTIVE: u32 = 259;
    const ERROR_ACCESS_DENIED: u32 = 5;

    #[link(name = "kernel32")]
    extern "system" {
        fn OpenProcess(access: u32, inherit: i32, process_id: u32) -> Handle;
        fn GetExitCodeProcess(process: Handle, exit_code: *mut u32) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
        fn GetLastError() -> u32;
    }

    let Some(pid) = pid else {
        return false;
    };
    // SAFETY: plain Win32 calls with a checked handle; every non-null handle is
    // closed before returning.
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return GetLastError() == ERROR_ACCESS_DENIED;
        }
        let mut exit_code = 0u32;
        let ok = GetExitCodeProcess(handle, &mut exit_code) != 0;
        CloseHandle(handle);
        ok && exit_code == STILL_ACTIVE
    }
}

#[cfg(not(any(unix, windows)))]
pub fn is_process_alive(pid: Option<u32>) -> bool {
    pid.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_conversion_is_total_for_non_utf8_entries() {
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt as _;

            let key = OsString::from_vec(vec![b'B', b'A', b'D', 0xFF]);
            let value = OsString::from_vec(vec![b'v', 0xFE, b'x']);
            let env = env_from_os(vec![
                (OsString::from("HOME"), OsString::from("/tmp/home")),
                (key, value),
            ]);
            assert_eq!(env.get("HOME").map(String::as_str), Some("/tmp/home"));
            assert!(env
                .iter()
                .any(|(key, value)| key.contains('\u{FFFD}') && value.contains('\u{FFFD}')));
        }
        #[cfg(not(unix))]
        {
            let env = env_from_os(vec![(OsString::from("HOME"), OsString::from("/tmp/home"))]);
            assert_eq!(env.get("HOME").map(String::as_str), Some("/tmp/home"));
        }
    }
}
