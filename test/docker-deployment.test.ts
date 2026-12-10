/**
 * Docker deployment regressions.
 *
 * The published image shipped without the OpenCode CLI, so on a VPS or on a
 * platform such as Railway — where a host binary cannot be bind-mounted — every
 * completion answered `503 upstream_unavailable`, `/ready` never turned green
 * and the container stayed `unhealthy`. The release workflow still passed,
 * because it probed `/health` (liveness) on an image started with
 * `OPENCODE_AUTOSTART=false`, which is the one configuration in which a missing
 * CLI cannot show up.
 *
 * These checks read the shipped files as text: the contract is the image, the
 * workflows and the documentation, not a loaded module. They deliberately do
 * not build an image — unit tests here never need Docker or the network.
 */
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function read(relativePath: string): string {
  return readFileSync(path.join(repoRoot, relativePath), "utf8");
}

const dockerfile = read("Dockerfile");
const ci = read(".github/workflows/ci.yml");
const publish = read(".github/workflows/publish.yml");

/** The `docker` job of the CI workflow, so a `/ready` in another job cannot satisfy a check. */
const ciDockerJob = ci.slice(ci.indexOf("  docker:"));

describe("the image is a complete deployment", () => {
  it("installs and bundles the OpenCode CLI the gateway spawns", () => {
    // The version is pinned to a release, so an unrelated upstream publish cannot
    // change what a built image contains.
    expect(dockerfile).toMatch(/ARG OPENCODE_CLI_VERSION=\d+\.\d+\.\d+/);
    expect(dockerfile).toContain('"@opencode/cli@${OPENCODE_CLI_VERSION}"');
    // The CLI is installed in its own stage and copied into the runtime image.
    expect(dockerfile).toMatch(/FROM node:[\d.]+-bookworm-slim AS opencode-cli/);
    expect(dockerfile).toContain(
      "COPY --from=opencode-cli /usr/local/lib/node_modules/@opencode /usr/local/lib/node_modules/@opencode",
    );
    // `findOpencodeBinary()` walks PATH before anything else, so the bundled
    // binary has to be reachable there under the name it looks for.
    expect(dockerfile).toMatch(/ln -s \S+ \/usr\/local\/bin\/opencode\b/);
  });

  it("keeps every platform binary it installs to exactly one", () => {
    // npm installs the glibc, musl and non-AVX2 builds for the target
    // architecture (four on amd64), each a ~250 MB executable. Without the
    // prune the published image is several times bigger for no benefit.
    expect(dockerfile).toContain("rm -rf");
    expect(dockerfile).toContain("@opencode/cli/node_modules/@opencode/*");
  });

  it("points OPENCODE_BIN at the bundled binary and proves it runs at build time", () => {
    expect(dockerfile).toContain("OPENCODE_BIN=/usr/local/bin/opencode");
    expect(dockerfile).toMatch(/^\s+opencode --version$/m);
  });

  it("keeps probing /ready, so a gateway that cannot serve is never reported healthy", () => {
    expect(dockerfile).toMatch(/^HEALTHCHECK .*$/m);
    expect(dockerfile).toContain("/ready");
  });
});

describe("CI proves the image can serve a caller", () => {
  it("boots the image with the default upstream and requires readiness", () => {
    // `OPENCODE_AUTOSTART=false` is what hid the missing CLI: it removes the very
    // code path under test.
    expect(ciDockerJob).not.toContain("OPENCODE_AUTOSTART=false");
    expect(ciDockerJob).toContain("/ready");
    expect(ciDockerJob).toMatch(/docker run --rm opencode-api:ci opencode --version/);
  });

  it("requires a non-empty model catalogue, not just a live process", () => {
    expect(ciDockerJob).toContain("/v1/models");
    expect(ciDockerJob).toContain('grep -q \'"id"\'');
  });
});

describe("the release gate proves the published image can serve a caller", () => {
  it("boots the pulled image with nothing but an API key and requires readiness", () => {
    expect(publish).not.toContain("OPENCODE_AUTOSTART=false");
    expect(publish).toContain("/ready");
    expect(publish).toMatch(/docker run --rm "\$IMAGE_REF" opencode --version/);
    // The amd64 runner never selects the arm64 variant, so the published arm64
    // layers have to be exercised on purpose.
    expect(publish).toContain("--platform linux/arm64");
  });

  it("requires a non-empty model catalogue before the release is reported good", () => {
    expect(publish).toContain("/v1/models");
    expect(publish).toContain('grep -q \'"id"\'');
  });
});

describe("the operator is told what the image needs", () => {
  it("documents that the CLI is bundled and that OPENCODE_API_KEYS is required", () => {
    const readme = read("README.md");
    const docker = readme.slice(readme.indexOf("## Docker usage"));
    expect(docker).toMatch(/bundles?\b|carries the gateway/);
    expect(docker).toContain("OPENCODE_API_KEYS");
    // The fail-closed guard is the first thing a fresh container hits, so the
    // section has to explain it rather than only the happy path.
    expect(docker).toMatch(/Refusing to start/);
  });

  it("keeps the compose override and the image default in step", () => {
    const compose = read("docker-compose.yml");
    expect(compose).toContain("OPENCODE_BIN: /usr/local/bin/opencode");
    expect(dockerfile).toContain("OPENCODE_BIN=/usr/local/bin/opencode");
  });
});
