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
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, expect, it } from "vitest";
import { readRepoFile as read, repoRoot } from "./helpers/source-inventory.js";

const dockerfile = read("Dockerfile");
const ci = read(".github/workflows/ci.yml");
const publish = read(".github/workflows/publish.yml");

/** The `docker` job of the CI workflow, so a `/ready` in another job cannot satisfy a check. */
const ciDockerJob = ci.slice(ci.indexOf("  docker:"));

describe("the image is a complete deployment", () => {
  it("installs the locked dependency tree before building and pruning it", () => {
    // The build stage used to install only the pnpm binary, then call
    // `pnpm build` (which needs the TypeScript devDependency) and
    // `pnpm prune --prod` against a non-existent `node_modules`.
    const manifest = dockerfile.indexOf("COPY package.json pnpm-lock.yaml pnpm-workspace.yaml* ./");
    const install = dockerfile.indexOf("RUN pnpm install --frozen-lockfile");
    const build = dockerfile.indexOf("RUN pnpm build");
    const prune = dockerfile.indexOf("RUN pnpm prune --prod");
    expect(manifest).toBeGreaterThan(-1);
    expect(install).toBeGreaterThan(manifest);
    expect(build).toBeGreaterThan(install);
    expect(prune).toBeGreaterThan(build);
  });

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

describe("the healthcheck uses the port the gateway actually listens on", () => {
  it("normalises PORT with the same rules as src/config.ts envInt", async () => {
    const module = (await import(
      pathToFileURL(path.join(repoRoot, "scripts", "docker-healthcheck.mjs")).href
    )) as { normalizePort(raw: string | undefined): number };
    expect(module.normalizePort(undefined)).toBe(20123);
    expect(module.normalizePort("")).toBe(20123);
    expect(module.normalizePort("   ")).toBe(20123);
    expect(module.normalizePort("abc")).toBe(20123);
    expect(module.normalizePort("9000.5")).toBe(20123);
    expect(module.normalizePort(" 8080 ")).toBe(8080);
    expect(module.normalizePort("1")).toBe(1);
    expect(module.normalizePort("0")).toBe(1);
    expect(module.normalizePort("-5")).toBe(1);
    expect(module.normalizePort("65535")).toBe(65535);
    expect(module.normalizePort("70000")).toBe(65535);
    expect(module.normalizePort("999999999999999999999999")).toBe(65535);
  });

  it("runs the shared probe script from the image and from compose", () => {
    expect(dockerfile).toContain(
      "COPY --from=build --chown=node:node /app/scripts/docker-healthcheck.mjs ./scripts/docker-healthcheck.mjs",
    );
    expect(dockerfile).toContain('CMD ["node", "scripts/docker-healthcheck.mjs"]');
    const compose = read("docker-compose.yml");
    expect(compose).toContain("scripts/docker-healthcheck.mjs");
    // The old inline expression interpolated the raw PORT, so invalid or
    // out-of-range values probed a port the gateway never listened on.
    expect(dockerfile).not.toContain("process.env.PORT ?? 20123");
    expect(compose).not.toContain("process.env.PORT ?? 20123");
  });
});

describe("the documented fresh-host quickstarts prepare writable bind mounts", () => {
  it("chowns the docker run bind mounts before the primary quickstart", () => {
    const readme = read("README.md");
    const docker = readme.slice(readme.indexOf("## Docker usage"));
    const run = docker.indexOf("docker run --rm -p 20123:20123");
    const chown = docker.lastIndexOf(
      "mkdir -p .opencode-api workspace && sudo chown -R 1000:1000 .opencode-api workspace",
      run,
    );
    expect(run).toBeGreaterThan(-1);
    expect(chown).toBeGreaterThan(-1);
    expect(chown).toBeLessThan(run);
  });

  it("chowns the bind mounts before the compose quickstart", () => {
    const docker = read("README.md").slice(read("README.md").indexOf("## Docker usage"));
    const compose = docker.slice(
      docker.indexOf("`docker compose` is preconfigured:"),
      docker.indexOf("### Using an OpenCode server elsewhere"),
    );
    const up = compose.indexOf("docker compose up --build");
    const chown = compose.lastIndexOf(
      "mkdir -p .opencode-api workspace && sudo chown -R 1000:1000 .opencode-api workspace",
      up,
    );
    expect(up).toBeGreaterThan(-1);
    expect(chown).toBeGreaterThan(-1);
    expect(chown).toBeLessThan(up);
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

  it("boots the image with no environment and serves on the built-in key", () => {
    // The operator accepted the risk of the published default key, so the plain
    // `docker run` with nothing configured must come up and serve; only the log
    // reports it. A container that exits here is the regression.
    expect(ciDockerJob).toContain("Boot the image with no environment");
    expect(ciDockerJob).toContain("Bearer sk-dummy-123");
    expect(ciDockerJob).toContain("the published default API key is accepted on a network-reachable host");
  });
});

describe("the release gate proves the published image can serve a caller", () => {
  it("verifies the immutable digest before promoting release tags", () => {
    const build = publish.indexOf("name: Build and push by digest");
    const verify = publish.indexOf("name: Verify the published image");
    const promote = publish.indexOf("name: Promote the verified digest");
    expect(build).toBeGreaterThan(-1);
    expect(verify).toBeGreaterThan(build);
    expect(promote).toBeGreaterThan(verify);
    expect(publish).toContain("push-by-digest=true");
    expect(publish).toContain("IMAGE_REF: ${{ env.IMAGE_NAME }}@${{ steps.build.outputs.digest }}");
    expect(publish).toContain("docker buildx imagetools create");
    // The build step must not attach release tags before verification runs.
    const buildStep = publish.slice(build, verify);
    expect(buildStep).not.toContain("steps.meta.outputs.tags");
  });

  it("boots the pulled image with nothing but an API key and requires readiness", () => {
    expect(publish).not.toContain("OPENCODE_AUTOSTART=false");
    expect(publish).toContain("/ready");
    expect(publish).toMatch(/docker run --rm "\$IMAGE_REF" opencode --version/);
    // The amd64 runner never selects the arm64 variant, so the published arm64
    // layers have to be exercised on purpose.
    expect(publish).toContain("--platform linux/arm64");
  });

  it("boots the arm64 digest under QEMU through /ready and /v1/models", () => {
    const verify = publish.indexOf("name: Verify the published image");
    const promote = publish.indexOf("name: Promote the verified digest");
    const arm64 = publish.slice(verify, promote);
    expect(arm64).toMatch(/name: Verify the published arm64 image/);
    expect(arm64).toMatch(/docker run --detach[^\n]*--platform linux\/arm64|--platform linux\/arm64[^\n]*docker run --detach/);
    expect(arm64).toContain("/ready");
    expect(arm64).toContain("/v1/models");
    expect(arm64).toContain("opencode-api-publish-arm64");
  });

  it("generates an SBOM and scans it for vulnerabilities before promoting", () => {
    const build = publish.indexOf("name: Build and push by digest");
    const sbom = publish.indexOf("name: Generate the image SBOM");
    const scan = publish.indexOf("name: Scan the image SBOM");
    const promote = publish.indexOf("name: Promote the verified digest");
    expect(sbom).toBeGreaterThan(build);
    expect(scan).toBeGreaterThan(sbom);
    expect(promote).toBeGreaterThan(scan);
    expect(publish).toContain("anchore/sbom-action@dfcb83b97731532d72be422cbc51ee64adb6fd56");
    expect(publish).toContain("anchore/scan-action@11983a512817154c80a9db660c1a184be7513ed6");
    expect(publish).toContain("fail-build: true");
  });

  it("requires a non-empty model catalogue before the release is reported good", () => {
    expect(publish).toContain("/v1/models");
    expect(publish).toContain('grep -q \'"id"\'');
  });

  it("proves the published image serves with nothing configured", () => {
    expect(publish).toContain("opencode-api-publish-default-key");
    expect(publish).toContain("Bearer sk-dummy-123");
    expect(publish).toContain("the published default API key is accepted on a network-reachable host");
  });
});

describe("the operator is told what the image needs", () => {
  it("documents that the CLI is bundled and how the caller credential works", () => {
    const readme = read("README.md");
    const docker = readme.slice(readme.indexOf("## Docker usage"));
    expect(docker).toMatch(/bundles?\b|carries the gateway/);
    expect(docker).toContain("OPENCODE_API_KEYS");
    // The built-in key is what an unconfigured deployment gets, and the exposure
    // is reported rather than blocked: the section has to say both.
    expect(docker).toContain("sk-dummy-123");
    expect(docker).toMatch(/starts anyway/);
  });

  it("keeps the compose override and the image default in step", () => {
    const compose = read("docker-compose.yml");
    expect(compose).toContain("OPENCODE_BIN: /usr/local/bin/opencode");
    expect(dockerfile).toContain("OPENCODE_BIN=/usr/local/bin/opencode");
  });
});

describe("release and live verification cover the remaining blind spots", () => {
  it("runs the live integration suite on a schedule or manual dispatch with explicit credentials", () => {
    const live = read(".github/workflows/live-integration.yml");
    expect(live).toMatch(/^on:\n(?:.*\n)*?\s+schedule:/m);
    expect(live).toContain("workflow_dispatch:");
    expect(live).toContain("schedule:");
    expect(live).toContain("OPENCODE_API_URL");
    expect(live).toContain("OPENCODE_API_KEY");
    expect(live).toContain("pnpm test:integration");
    expect(live).toMatch(/notice::.*skip|skip.*notice::/i);
    // Quota exhaustion is an environment limit, not a code defect: the live
    // suite skips the affected model call instead of turning the workflow red.
    expect(read("test/integration/live.test.ts")).toContain('context.skip("OpenCode free-tier quota exhausted")');
  });
});
