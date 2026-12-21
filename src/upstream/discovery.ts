/**
 * Discovery of the OpenCode CLI executable and of a running OpenCode server.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

export interface ServiceDescriptor {
  url: string;
  password?: string;
  pid?: number;
  version?: string;
  id?: string;
}

function isFile(candidate: string): boolean {
  try {
    return fs.statSync(candidate).isFile();
  } catch {
    return false;
  }
}

/**
 * True when `candidate` is a file this process may execute.
 *
 * Windows has no `X_OK` semantics, so a regular file is enough there. On POSIX a
 * stray non-executable `opencode` earlier on `PATH` used to shadow the real CLI;
 * spawning it then failed with EACCES and the gateway entered start backoff
 * instead of trying the next candidate.
 */
function isRunnable(candidate: string): boolean {
  if (!isFile(candidate)) return false;
  if (process.platform === "win32") return true;
  try {
    fs.accessSync(candidate, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Candidate executable names, most specific first.
 *
 * Windows `.ps1`/`.cmd` shims are deliberately excluded: they cannot be spawned
 * without a shell, and the npm package ships the real `opencode.exe` next to
 * them.
 */
const EXECUTABLE_NAMES: readonly string[] =
  process.platform === "win32" ? ["opencode.exe", "opencode2.exe"] : ["opencode", "opencode2"];

/** Directories that commonly hold a globally installed OpenCode CLI. */
function knownInstallDirs(): string[] {
  const dirs: string[] = [];
  const home = os.homedir();

  if (process.platform === "win32") {
    const appData = process.env["APPDATA"];
    if (appData) {
      dirs.push(path.join(appData, "npm", "node_modules", "@opencode", "cli", "bin"));
      dirs.push(path.join(appData, "npm"));
    }
    const localAppData = process.env["LOCALAPPDATA"];
    if (localAppData) {
      dirs.push(path.join(localAppData, "pnpm"));
      dirs.push(path.join(localAppData, "Programs", "opencode"));
    }
  } else {
    dirs.push("/usr/local/bin", "/usr/bin", "/opt/homebrew/bin", path.join(home, ".local", "bin"));
    dirs.push(path.join(home, ".bun", "bin"));
    dirs.push(path.join(home, ".opencode", "bin"));
  }

  // Version-managed Node installations keep global bins in per-version folders.
  if (process.env["PNPM_HOME"]) dirs.push(process.env["PNPM_HOME"]);
  if (process.env["NVM_BIN"]) dirs.push(process.env["NVM_BIN"]);
  if (process.env["VOLTA_HOME"]) dirs.push(path.join(process.env["VOLTA_HOME"], "bin"));
  dirs.push(path.join(home, ".cache", "opencode", "bin"));

  return dirs;
}

/**
 * Locate the OpenCode CLI executable.
 *
 * Resolution order: explicit path, `PATH` lookup, then well-known global
 * installation directories.
 */
export function findOpencodeBinary(explicit?: string): string | undefined {
  if (explicit) {
    const resolved = path.resolve(explicit);
    return isRunnable(resolved) ? resolved : undefined;
  }

  const pathEntries = (process.env["PATH"] ?? "").split(path.delimiter).filter(Boolean);
  for (const dir of pathEntries) {
    for (const name of EXECUTABLE_NAMES) {
      const candidate = path.join(dir, name);
      if (isRunnable(candidate)) return candidate;
    }
  }

  for (const dir of knownInstallDirs()) {
    for (const name of EXECUTABLE_NAMES) {
      const candidate = path.join(dir, name);
      if (isRunnable(candidate)) return candidate;
    }
  }

  return undefined;
}

/** Directories that may hold `service.json` written by a running OpenCode server. */
export function serviceDescriptorPaths(): string[] {
  const home = os.homedir();
  const stateHome = process.env["XDG_STATE_HOME"] ?? path.join(home, ".local", "state");
  const configHome = process.env["XDG_CONFIG_HOME"] ?? path.join(home, ".config");
  return [
    path.join(stateHome, "opencode", "service.json"),
    path.join(configHome, "opencode", "service.json"),
  ];
}

/** Read the descriptor of a background OpenCode server, if one is present. */
export function readServiceDescriptor(): ServiceDescriptor | undefined {
  for (const candidate of serviceDescriptorPaths()) {
    try {
      const raw = fs.readFileSync(candidate, "utf8");
      const parsed: unknown = JSON.parse(raw);
      if (typeof parsed !== "object" || parsed === null) continue;
      const record = parsed as Record<string, unknown>;
      const url = typeof record["url"] === "string" ? record["url"] : undefined;
      if (!url) continue;
      return {
        url,
        password: typeof record["password"] === "string" ? record["password"] : undefined,
        pid: typeof record["pid"] === "number" ? record["pid"] : undefined,
        version: typeof record["version"] === "string" ? record["version"] : undefined,
        id: typeof record["id"] === "string" ? record["id"] : undefined,
      };
    } catch {
      // Ignore missing or malformed descriptors and keep looking.
    }
  }
  return undefined;
}

/** Best-effort check that a PID is still alive. */
export function isProcessAlive(pid: number | undefined): boolean {
  if (pid === undefined) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // `EPERM` means the process exists but belongs to another user: treating it
    // as dead made the gateway skip a live discovered service on a shared host
    // and spawn a second server.
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}
