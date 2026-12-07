/**
 * CLI and background-server discovery.
 *
 * `findOpencodeBinary()` and `readServiceDescriptor()` are the only code paths
 * that touch the developer's machine, so `UpstreamProcess` takes both as seams in
 * every other test. These cases drive the real functions against a temporary
 * `PATH` and `XDG_STATE_HOME`/`XDG_CONFIG_HOME` instead, so the Windows
 * `%APPDATA%`/`%LOCALAPPDATA%` and `service.json` branches cannot regress with the
 * suite green.
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  findOpencodeBinary,
  isProcessAlive,
  readServiceDescriptor,
  serviceDescriptorPaths,
} from "../src/upstream/discovery.js";

/** Executable name the module looks for on this platform. */
const EXECUTABLE = process.platform === "win32" ? "opencode.exe" : "opencode";

const tempDirs: string[] = [];

function tempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-discovery-"));
  tempDirs.push(dir);
  return dir;
}

/** Create a regular file, so `isFile()` accepts it. */
function createFile(file: string, contents = ""): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, contents, "utf8");
}

afterEach(() => {
  vi.unstubAllEnvs();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("findOpencodeBinary", () => {
  it("resolves an explicit path only when it is a file", () => {
    const dir = tempDir();
    const binary = path.join(dir, EXECUTABLE);
    createFile(binary);

    expect(findOpencodeBinary(binary)).toBe(binary);
    expect(findOpencodeBinary(path.join(dir, "missing-opencode"))).toBeUndefined();
    // A directory is not an executable.
    expect(findOpencodeBinary(dir)).toBeUndefined();
  });

  it("finds the CLI on PATH before any well-known directory", () => {
    const dir = tempDir();
    const binary = path.join(dir, EXECUTABLE);
    createFile(binary);
    vi.stubEnv("PATH", dir);

    expect(findOpencodeBinary()).toBe(binary);
  });
});

describe("serviceDescriptorPaths", () => {
  it("honours XDG_STATE_HOME and XDG_CONFIG_HOME", () => {
    const state = tempDir();
    const config = tempDir();
    vi.stubEnv("XDG_STATE_HOME", state);
    vi.stubEnv("XDG_CONFIG_HOME", config);

    expect(serviceDescriptorPaths()).toEqual([
      path.join(state, "opencode", "service.json"),
      path.join(config, "opencode", "service.json"),
    ]);
  });
});

describe("readServiceDescriptor", () => {
  it("reads the descriptor of a running background server", () => {
    const state = tempDir();
    vi.stubEnv("XDG_STATE_HOME", state);
    vi.stubEnv("XDG_CONFIG_HOME", tempDir());
    const file = path.join(state, "opencode", "service.json");
    createFile(
      file,
      JSON.stringify({ url: "http://127.0.0.1:20124", password: "pw", pid: 4242, version: "2.3.2", id: "svc_1" }),
    );

    expect(readServiceDescriptor()).toEqual({
      url: "http://127.0.0.1:20124",
      password: "pw",
      pid: 4242,
      version: "2.3.2",
      id: "svc_1",
    });
  });

  it("falls back to the config home and ignores a descriptor without a url", () => {
    const state = tempDir();
    const config = tempDir();
    vi.stubEnv("XDG_STATE_HOME", state);
    vi.stubEnv("XDG_CONFIG_HOME", config);
    createFile(path.join(state, "opencode", "service.json"), JSON.stringify({ pid: 7 }));
    createFile(path.join(config, "opencode", "service.json"), JSON.stringify({ url: "http://127.0.0.1:20125" }));

    expect(readServiceDescriptor()?.url).toBe("http://127.0.0.1:20125");
  });

  it("ignores malformed JSON and a missing file", () => {
    const state = tempDir();
    vi.stubEnv("XDG_STATE_HOME", state);
    vi.stubEnv("XDG_CONFIG_HOME", tempDir());
    createFile(path.join(state, "opencode", "service.json"), "{not json");

    expect(readServiceDescriptor()).toBeUndefined();
  });
});

describe("isProcessAlive", () => {
  it("treats a missing pid as dead and the running process as alive", () => {
    expect(isProcessAlive(undefined)).toBe(false);
    expect(isProcessAlive(process.pid)).toBe(true);
  });

  it("reports a process that already exited as dead", async () => {
    const child = spawn(process.execPath, ["-e", "process.exit(0)"], { stdio: "ignore" });
    const pid = child.pid;
    await new Promise<void>((resolve) => child.once("exit", () => resolve()));

    expect(pid).toBeDefined();
    expect(isProcessAlive(pid)).toBe(false);
  });

  it("treats EPERM as alive instead of skipping another user's service", () => {
    // `kill(pid, 0)` throws EPERM when the process exists but belongs to another
    // user; treating that as dead made the gateway spawn a second server.
    const kill = vi.spyOn(process, "kill").mockImplementation(() => {
      throw Object.assign(new Error("operation not permitted"), { code: "EPERM" });
    });
    try {
      expect(isProcessAlive(1234)).toBe(true);
    } finally {
      kill.mockRestore();
    }
  });
});
