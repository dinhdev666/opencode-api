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
import { describe, expect, it } from "vitest";
import { readRepoFile as read } from "./helpers/source-inventory.js";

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
