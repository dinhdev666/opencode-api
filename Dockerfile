# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# OpenCode API container image.
#
# This image is self-contained: it ships the gateway (`dist/`) *and* the OpenCode
# CLI 2.x it supervises, so a plain deployment works on a VPS or on a platform
# such as Railway where a host binary cannot be bind-mounted:
#
#   docker run -p 20123:20123 -e OPENCODE_API_KEYS=<secret> opencode-api:latest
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
# The OpenCode CLI, installed in its own stage.
#
# It is a platform-specific native binary (~250 MB), so keeping it out of the
# application build stage means an application change reuses this layer instead
# of downloading the CLI again. `npm install` runs on the *target* platform under
# buildx, so the linux/amd64 and linux/arm64 images each get their own binary.
#
# The default version is one of the releases the gateway's upstream contract was
# verified against (README "The upstream connection works" / docs/ARCHITECTURE.md
# §2 list 2.3.2 and 2.4.3). Pin a different 2.x release with
# `--build-arg OPENCODE_CLI_VERSION=2.x.y`.
FROM node:25-bookworm-slim AS opencode-cli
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
FROM node:25-bookworm-slim AS build
WORKDIR /app

# pnpm is installed through npm, pinned to the `packageManager` field, rather
# than through `corepack enable`. Corepack is a bundled tool that Node has
# already started removing from the distribution (it is absent from Node 25), so
# `corepack enable` made a base-image major bump — exactly what Dependabot
# proposes — fail with `corepack: not found` instead of with a useful error.
# `npm install --global` works on every Node and npm version tested (npm 10, 11
# and 12); pnpm's bin shim runs even where npm blocks the package's install
# scripts, which npm does from version 11 on, so this does not silently produce a
# broken pnpm. The version is read from `package.json` so CI, the workspace and
# the image cannot disagree about it; `pnpm --version` proves the install worked
# during the build.
#
# The lockfile and manifest are copied first so the dependency layer is cached.
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml* ./
RUN set -eux; \
    pnpm_version="$(node -p "require('./package.json').packageManager.split('@').pop()")"; \
    npm install --global --no-fund --no-audit "pnpm@${pnpm_version}"; \
    npm cache clean --force; \
    pnpm --version

# Install the locked dependency tree before copying source and building.
# `pnpm build` runs `tsc` from the devDependencies, and the production-only
# prune below needs a `node_modules` tree to prune; without this step the build
# stage failed with `tsc: not found` and the runtime stage copied nothing.
RUN pnpm install --frozen-lockfile

COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
# `pnpm build` runs `scripts/clean-dist.mjs` before `tsc`, so the build stage
# needs the scripts directory too.
COPY scripts ./scripts
RUN pnpm build

# Produce a pruned, production-only dependency tree (dist is already built).
RUN pnpm prune --prod

# ------------------------------------------------------------------ runtime ---
FROM node:25-bookworm-slim AS runtime
WORKDIR /app

ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=20123

# The bundled OpenCode CLI. Copied as the `@opencode/*` tree a global npm install
# produces, then linked into PATH exactly as npm would, so
# `findOpencodeBinary()` resolves it without any configuration.
COPY --from=opencode-cli /usr/local/lib/node_modules/@opencode /usr/local/lib/node_modules/@opencode
RUN ln -s ../lib/node_modules/@opencode/cli/bin/opencode.exe /usr/local/bin/opencode \
 && ln -s ../lib/node_modules/@opencode/cli/bin/opencode.exe /usr/local/bin/opencode2

# The runtime never needs a package manager, so no pnpm is installed here and
# nothing is fetched. Copy the built app, owned by the unprivileged user that
# Debian's node image already provides (uid/gid 1000).
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/dist ./dist
COPY --from=build --chown=node:node /app/package.json ./package.json
# The healthcheck normalises PORT exactly as src/config.ts does, so an invalid
# or out-of-range value probes the port the gateway actually bound.
COPY --from=build --chown=node:node /app/scripts/docker-healthcheck.mjs ./scripts/docker-healthcheck.mjs

# Default state and workspace directories. Mount volumes over these so state
# survives a container replacement. `COPY --chown` above keeps them writable by
# the node user only if the mount is.
RUN mkdir -p /data /workspace && chown -R node:node /data /workspace
VOLUME ["/data", "/workspace"]

ENV OPENCODE_DATA_DIR=/data \
    OPENCODE_WORKDIR=/workspace \
    OPENCODE_BIN=/usr/local/bin/opencode

USER node

EXPOSE 20123

# Probe `/ready`: /health is liveness only, so it answers 200 even
# when the upstream is unreachable and an orchestrator would keep routing
# traffic into a gateway whose completions all fail. With the bundled CLI the
# default configuration reaches readiness within seconds and without network
# access or provider credentials, so this passes out of the box; a deployment
# that points `OPENCODE_SERVER_URL` at an unreachable server is reported
# `unhealthy` on purpose. Runs a small Node script rather than wget/curl so no
# extra packages are needed and the probe shares the gateway's PORT rules
# (trim, strict integer, fallback 20123, clamp to 1-65535).
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["node", "scripts/docker-healthcheck.mjs"]

CMD ["node", "dist/index.js"]
