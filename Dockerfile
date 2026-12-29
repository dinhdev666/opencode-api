# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# OpenCode API container image.
#
# The image is self-contained: it ships the Rust gateway binary (`opencode-api`)
# *and* the OpenCode CLI 2.x it supervises, so a plain deployment works on a VPS
# or on a platform such as Railway where a host binary cannot be bind-mounted:
#
#   docker run -p 20123:20123 -e OPENCODE_API_KEYS=<secret> opencode-api:latest
#
# The runtime image is Debian slim with the gateway binary, CA certificates and
# the bundled CLI. It contains **no Node.js runtime** and no Node dependencies.
# The `opencode-cli` stage below uses a Node base image only as the installer
# for the upstream `@opencode/cli` npm package; its native CLI binary is copied
# forward and the Node toolchain is discarded.
#
# `OPENCODE_API_KEYS` is strongly recommended, not required: the image binds
# `HOST=0.0.0.0`, so a container that still accepts the built-in development key
# `sk-dummy-123` is reachable from the network with a credential published in
# this repository. That combination is reported at `error` level and on stderr,
# but the gateway **starts anyway** rather than crash-looping a fresh
# deployment. Set a secret of your own, or `OPENCODE_ALLOW_NO_AUTH=true` on a
# host only trusted clients can reach.
#
# Two overrides remain supported: `OPENCODE_BIN` points at a different CLI binary
# (for example one bind-mounted into the container), and `OPENCODE_SERVER_URL`
# plus `OPENCODE_SERVER_PASSWORD` use an `opencode serve` that runs elsewhere.
# ---------------------------------------------------------------------------

# ------------------------------------------------------------------- cli ---
# The OpenCode CLI, installed in its own build stage.
#
# It is a platform-specific native binary (~250 MB), so keeping it out of the
# gateway build stage means an application change reuses this layer instead of
# downloading the CLI again. `npm install` runs on the *target* platform under
# buildx, so the linux/amd64 and linux/arm64 images each get their own binary.
# Node is only the package installer here; nothing from this image's Node
# runtime is copied into the final stage except the `@opencode` package tree.
#
# The default version is one of the releases the gateway's upstream contract was
# verified against. Pin a different 2.x release with
# `--build-arg OPENCODE_CLI_VERSION=2.x.y`.
FROM node:22-bookworm-slim AS opencode-cli
ARG OPENCODE_CLI_VERSION=2.4.3
RUN set -eux; \
    npm install --global --no-fund --no-audit "@opencode/cli@${OPENCODE_CLI_VERSION}"; \
    npm cache clean --force; \
    # The wrapper's optional dependencies declare only `os`/`cpu`, so npm installs
    # every compatible build for the target architecture — two on arm64 (glibc and
    # musl) and four on amd64 (glibc, musl, and their non-AVX2 "baseline"
    # variants), each a ~250 MB native binary. The postinstall links the one build
    # that matches this platform onto `bin/opencode.exe`; the rest are dead weight.
    # Keep only the package the linked binary actually came from (a hardlink, so
    # the same device+inode; a copy is kept if postinstall copied instead).
    chosen="$(stat -c '%d:%i' /usr/local/lib/node_modules/@opencode/cli/bin/opencode.exe)"; \
    for dir in /usr/local/lib/node_modules/@opencode/cli/node_modules/@opencode/*; do \
      binary="${dir}/bin/opencode"; \
      if [ -f "$binary" ] && [ "$(stat -c '%d:%i' "$binary")" = "$chosen" ]; then continue; fi; \
      rm -rf "$dir"; \
    done; \
    # Prove the binary runs on this platform and architecture during the build
    # instead of at the first completion, and prove the prune above did not remove
    # the one build that matters. This is the build's own guard for both.
    opencode --version

# ------------------------------------------------------------------ build ---
# The Rust gateway. The dependency layer is cached separately: a dummy crate
# with the real manifest and lockfile builds every dependency first, then the
# real sources replace it so only the gateway crate itself is recompiled.
FROM rust:1.100-bookworm AS build
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
RUN set -eux; \
    mkdir -p src; \
    printf 'fn main() {}\n' > src/main.rs; \
    : > src/lib.rs; \
    cargo build --release --locked --bin opencode-api; \
    rm -rf src

COPY src ./src
RUN set -eux; \
    # Source files copied from the build context can carry older mtimes than
    # the dependency-layer dummy binary, so refresh them before building.
    find src -type f -exec touch {} +; \
    cargo build --release --locked --bin opencode-api; \
    ./target/release/opencode-api --version | grep -Fx "opencode-api 2.0.0"

# ------------------------------------------------------------------ runtime ---
FROM debian:bookworm-slim AS runtime
WORKDIR /app

ENV HOST=0.0.0.0 \
    PORT=20123

# CA certificates are required for TLS to an external OPENCODE_SERVER_URL and
# for remote media downloads (`NODE_EXTRA_CA_CERTS` adds a private PEM bundle at
# runtime). The readiness probe is the gateway's own `healthcheck` subcommand,
# so the image needs neither curl/wget nor Node for HEALTHCHECK.
RUN set -eux; \
    apt-get update; \
    apt-get install --no-install-recommends --yes ca-certificates; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --gid 1000 opencode; \
    useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin opencode; \
    mkdir -p /data /workspace; \
    chown -R opencode:opencode /data /workspace

# The bundled OpenCode CLI. Copied as the `@opencode/*` tree a global npm install
# produces, then linked into PATH exactly as npm would, so CLI discovery
# resolves it without any configuration.
COPY --from=opencode-cli /usr/local/lib/node_modules/@opencode /usr/local/lib/node_modules/@opencode
RUN ln -s ../lib/node_modules/@opencode/cli/bin/opencode.exe /usr/local/bin/opencode \
 && ln -s ../lib/node_modules/@opencode/cli/bin/opencode.exe /usr/local/bin/opencode2

COPY --from=build /app/target/release/opencode-api /usr/local/bin/opencode-api

VOLUME ["/data", "/workspace"]

ENV OPENCODE_DATA_DIR=/data \
    OPENCODE_WORKDIR=/workspace \
    OPENCODE_BIN=/usr/local/bin/opencode

USER opencode

EXPOSE 20123

# Probe `/ready`: /health is liveness only, so it answers 200 even when the
# upstream is unreachable and an orchestrator would keep routing traffic into a
# gateway whose completions all fail. With the bundled CLI the default
# configuration reaches readiness within seconds and without network access or
# provider credentials, so this passes out of the box; a deployment that points
# `OPENCODE_SERVER_URL` at an unreachable server is reported `unhealthy` on
# purpose. `opencode-api healthcheck` reads PORT with the gateway's own rules
# (trim, strict integer, clamp to 1-65535, fallback 20123) and requests
# `http://127.0.0.1:<port>/ready`.
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["opencode-api", "healthcheck"]

CMD ["opencode-api"]
