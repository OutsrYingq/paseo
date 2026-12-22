# syntax=docker/dockerfile:1

ARG NODE_IMAGE=node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070
# Build the workspace packages once, on the build host. The output is plain JS and is
# the same for every target architecture.
FROM --platform=$BUILDPLATFORM ${NODE_IMAGE} AS build

ARG PASEO_VERSION
ARG NPM_REGISTRY=https://registry.npmjs.org
ARG SKIP_WEB_UI=false

ENV ONNXRUNTIME_NODE_INSTALL=skip

WORKDIR /tmp/paseo-src
COPY package.json package-lock.json ./
COPY plugins/package.json ./plugins/package.json
COPY packages/expo-two-way-audio/package.json ./packages/expo-two-way-audio/package.json
COPY packages/react-native-enriched-markdown/package.json packages/react-native-enriched-markdown/postinstall.mjs ./packages/react-native-enriched-markdown/
COPY packages/highlight/package.json ./packages/highlight/package.json
COPY packages/plugin/package.json ./packages/plugin/package.json
COPY packages/protocol/package.json ./packages/protocol/package.json
COPY packages/workflows/package.json ./packages/workflows/package.json
COPY packages/client/package.json ./packages/client/package.json
COPY packages/server/package.json ./packages/server/package.json
COPY packages/app/package.json ./packages/app/package.json
COPY packages/relay/package.json ./packages/relay/package.json
COPY packages/website/package.json ./packages/website/package.json
COPY packages/desktop/package.json ./packages/desktop/package.json
COPY packages/cli/package.json ./packages/cli/package.json
COPY patches/ ./patches/
COPY scripts/postinstall-patches.mjs ./scripts/postinstall-patches.mjs

RUN --mount=type=cache,target=/root/.npm \
    set -eux; \
    if [ -n "${PASEO_VERSION:-}" ]; then \
      test "$(node -p "require('./package.json').version")" = "${PASEO_VERSION}"; \
    fi; \
    node -e 'const fs=require("node:fs"); const pkg=JSON.parse(fs.readFileSync("package.json","utf8")); delete pkg.scripts.prepare; fs.writeFileSync("package.json", `${JSON.stringify(pkg)}\n`);'; \
    npm ci --registry="${NPM_REGISTRY}"

COPY . .

RUN set -eux; \
    npm run build:server; \
    if [ "${SKIP_WEB_UI}" != "true" ]; then \
      npm run build:daemon-web-ui; \
    fi

# Assemble the daemon's runtime closure on the target platform, from the root
# package-lock.json, root overrides and root patches/, the way the Nix package does.
# Only the daemon workspaces are installed, so native packages (node-pty, the sherpa
# speech runtime) resolve for the architecture the image runs on.
FROM ${NODE_IMAGE} AS closure

ARG NPM_REGISTRY=https://registry.npmjs.org
ARG SKIP_WEB_UI=false

ENV ONNXRUNTIME_NODE_INSTALL=skip

WORKDIR /tmp/paseo-src
COPY package.json package-lock.json ./
COPY plugins/package.json ./plugins/package.json
COPY packages/expo-two-way-audio/package.json ./packages/expo-two-way-audio/package.json
COPY packages/react-native-enriched-markdown/package.json packages/react-native-enriched-markdown/postinstall.mjs ./packages/react-native-enriched-markdown/
COPY packages/highlight/package.json ./packages/highlight/package.json
COPY packages/plugin/package.json ./packages/plugin/package.json
COPY packages/protocol/package.json ./packages/protocol/package.json
COPY packages/workflows/package.json ./packages/workflows/package.json
COPY packages/client/package.json ./packages/client/package.json
COPY packages/server/package.json ./packages/server/package.json
COPY packages/app/package.json ./packages/app/package.json
COPY packages/relay/package.json ./packages/relay/package.json
COPY packages/website/package.json ./packages/website/package.json
COPY packages/desktop/package.json ./packages/desktop/package.json
COPY packages/cli/package.json ./packages/cli/package.json
COPY patches/ ./patches/
COPY scripts/postinstall-patches.mjs ./scripts/postinstall-patches.mjs

RUN --mount=type=cache,target=/root/.npm \
    set -eux; \
    npm ci --ignore-scripts --include-workspace-root \
      --registry="${NPM_REGISTRY}" \
      --workspace=@getpaseo/server \
      --workspace=@getpaseo/cli; \
    PATH="$PWD/node_modules/.bin:$PATH" node scripts/postinstall-patches.mjs

COPY . .

COPY --from=build /tmp/paseo-src/packages/highlight/dist packages/highlight/dist
COPY --from=build /tmp/paseo-src/packages/relay/dist packages/relay/dist
COPY --from=build /tmp/paseo-src/packages/protocol/dist packages/protocol/dist
COPY --from=build /tmp/paseo-src/packages/client/dist packages/client/dist
COPY --from=build /tmp/paseo-src/packages/plugin/dist packages/plugin/dist
COPY --from=build /tmp/paseo-src/packages/server/dist packages/server/dist
COPY --from=build /tmp/paseo-src/packages/cli/dist packages/cli/dist

RUN set -eux; \
    mkdir -p /opt/paseo; \
    node scripts/trace-daemon.mjs > daemon-files.txt; \
    grep -v '^$' daemon-files.txt | tar --no-recursion -T - -cf - | tar -xf - -C /opt/paseo; \
    cp package.json /opt/paseo/; \
    if [ "${SKIP_WEB_UI}" != "true" ]; then \
      cp -r packages/server/dist/server/web-ui /opt/paseo/packages/server/dist/server/; \
    fi

FROM ${NODE_IMAGE}

ARG PASEO_WEB_UI_ENABLED=true

ENV HOME=/home/paseo \
    PASEO_HOME=/home/paseo/.paseo \
    PASEO_LISTEN=0.0.0.0:6767 \
    PASEO_WEB_UI_ENABLED=${PASEO_WEB_UI_ENABLED} \
    PASEO_LOG_FORMAT=json \
    PASEO_LOG_LEVEL=info \
    CLAUDE_CONFIG_DIR=/home/paseo/.claude \
    CODEX_HOME=/home/paseo/.codex \
    XDG_CONFIG_HOME=/home/paseo/.config \
    XDG_DATA_HOME=/home/paseo/.local/share \
    XDG_STATE_HOME=/home/paseo/.local/state \
    XDG_CACHE_HOME=/home/paseo/.cache \
    ONNXRUNTIME_NODE_INSTALL=skip

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      git \
      gosu \
      lbzip2 \
      openssh-client \
      procps \
      tini; \
    rm -rf /var/lib/apt/lists/*

COPY --from=closure /opt/paseo /opt/paseo
RUN set -eux; \
    ln -s /opt/paseo/packages/cli/bin/paseo /usr/local/bin/paseo; \
    server_entry=/opt/paseo/packages/server/dist/scripts/supervisor-entrypoint.js; \
    test -f "$server_entry"; \
    printf '%s\n' "$server_entry" > /etc/paseo-server-entry; \
    node --check "$server_entry"; \
    paseo --version

RUN set -eux; \
    existing_group="$(getent group 1000 | cut -d: -f1 || true)"; \
    if [ -n "$existing_group" ] && [ "$existing_group" != "paseo" ]; then \
      groupmod --new-name paseo "$existing_group"; \
    elif [ -z "$existing_group" ]; then \
      groupadd --gid 1000 paseo; \
    fi; \
    existing_user="$(getent passwd 1000 | cut -d: -f1 || true)"; \
    if [ -n "$existing_user" ] && [ "$existing_user" != "paseo" ]; then \
      usermod --login paseo --gid paseo --home /home/paseo --shell /bin/bash "$existing_user"; \
    elif [ -z "$existing_user" ]; then \
      useradd --uid 1000 --gid paseo --create-home --home-dir /home/paseo --shell /bin/bash paseo; \
    fi; \
    mkdir -p \
      /workspace \
      "$PASEO_HOME" \
      "$CLAUDE_CONFIG_DIR" \
      "$CODEX_HOME" \
      "$XDG_CONFIG_HOME" \
      "$XDG_DATA_HOME" \
      "$XDG_STATE_HOME" \
      "$XDG_CACHE_HOME"; \
    chown -R paseo:paseo /home/paseo /workspace

COPY docker/base/rootfs/ /
RUN chmod +x /usr/local/bin/paseo-docker-entrypoint

WORKDIR /workspace

EXPOSE 6767
VOLUME ["/home/paseo"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD node -e "const listen=process.env.PASEO_LISTEN||'0.0.0.0:6767'; const m=listen.match(/:(\\d+)$/); const port=m?Number(m[1]):6767; require('http').get({hostname:'127.0.0.1',port,path:'/api/health'},r=>process.exit(r.statusCode===200?0:1)).on('error',()=>process.exit(1))"

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/paseo-docker-entrypoint"]
