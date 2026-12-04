# Supported target: linux/amd64. Pins resolved from official sources 2026-12-03.
FROM rust:1.100.1-trixie@sha256:93e5c1d19bd4c5af43700bb09111ce7de1f34e1658ce9a6ecb31c1e3054532c0 AS build
ARG ELIOT_GIT_SHA
RUN useradd --uid 10001 --create-home swarm \
    && install -d -o 10001 -g 10001 /src /target
# Lint the Linux-only code paths the Windows CI gate never sees. Build stage
# only: the runtime image stays free of toolchains.
RUN rustup component add clippy
WORKDIR /src
ENV CARGO_HOME=/home/swarm/.cargo CARGO_TARGET_DIR=/target RUSTUP_TOOLCHAIN=1.100.1 \
    CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
COPY --chown=10001:10001 . .
USER 10001:10001
# Exercise the Linux platform as the same unprivileged UID as the runtime.
RUN ELIOT_BUILD_GIT_SHA_OVERRIDE=${ELIOT_GIT_SHA:-} cargo build --locked -p eliot -p eliot-daemon -p eliot-plugin-opencode --all-targets

FROM debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d AS runtime-base
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash ca-certificates curl git jq libatomic1 procps ripgrep unzip xz-utils \
    && rm -rf /var/lib/apt/lists/*

FROM runtime-base AS harnesses
SHELL ["/bin/bash", "-euo", "pipefail", "-c"]
# Official versioned installers. Keep their installed packages and notices together.
RUN curl -fsSL https://chatgpt.com/codex/install.sh -o /tmp/codex-install.sh \
    && CODEX_HOME=/opt/codex CODEX_INSTALL_DIR=/usr/local/bin \
       CODEX_NON_INTERACTIVE=true sh /tmp/codex-install.sh --release 0.173.0 \
    && /usr/local/bin/codex --version
RUN mkdir -p /opt/claude \
    && curl -fsSL https://claude.ai/install.sh -o /tmp/claude-install.sh \
    && HOME=/opt/claude bash /tmp/claude-install.sh 2.1.335 \
    && ln -s /opt/claude/.local/bin/claude /usr/local/bin/claude \
    && claude --version
RUN mkdir -p /opt/opencode \
    && curl -fsSL https://opencode.ai/v2/install -o /tmp/opencode-install.sh \
    && HOME=/opt/opencode bash /tmp/opencode-install.sh --version 2.4.4 --no-modify-path \
    && ln -s /opt/opencode/.opencode/bin/opencode /usr/local/bin/opencode \
    && opencode --version
# Official release artifacts selected by the vendors' Linux installer manifests.
# Muse's launcher auto-updates, so invoke its frozen native payload directly.
RUN curl -fsSL 'https://lookaside.facebook.com/lookaside/muse/download/?channel=muse&version=1.4.25-R9361.1&file=muse-x86-linux' -o /usr/local/bin/muse \
    && echo 'c1b728fb9732503c5e1869e3ad2f2c9bdb5b2638fb4cf398d6e2c46aa6d8f94a  /usr/local/bin/muse' | sha256sum --check \
    && chmod 0755 /usr/local/bin/muse \
    && muse --version

FROM runtime-base AS antigravity
SHELL ["/bin/bash", "-euo", "pipefail", "-c"]
# Resolve the current official Linux x64 release. SHA-512 binds the downloaded
# archive to Google's manifest before the one native payload is extracted.
RUN curl -fsSL 'https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json' -o /tmp/agy-manifest.json \
    && version=$(jq -er '.version | select(test("^[0-9]+\\.[0-9]+\\.[0-9]+$"))' /tmp/agy-manifest.json) \
    && url=$(jq -er '.url | select(startswith("https://storage.googleapis.com/antigravity-public/antigravity-cli/"))' /tmp/agy-manifest.json) \
    && checksum=$(jq -er '.sha512 | select(test("^[0-9a-f]{128}$"))' /tmp/agy-manifest.json) \
    && [[ "$url" == "https://storage.googleapis.com/antigravity-public/antigravity-cli/${version}-"*/linux-x64/cli_linux_x64.tar.gz ]] \
    && curl -fsSL "$url" -o /tmp/agy.tar.gz \
    && printf '%s  %s\n' "$checksum" /tmp/agy.tar.gz | sha512sum --check --strict \
    && mkdir /opt/agy \
    && tar -xzf /tmp/agy.tar.gz -C /opt/agy antigravity \
    && test -x /opt/agy/antigravity \
    && test "$(/opt/agy/antigravity --version)" = "$version" \
    && rm /tmp/agy-manifest.json /tmp/agy.tar.gz

FROM runtime-base AS scanner
SHELL ["/bin/bash", "-euo", "pipefail", "-c"]
WORKDIR /tmp/scanner
# GitHub CLI 2.106.0 supports public release downloads without credentials.
RUN curl -fsSLO https://github.com/cli/cli/releases/download/v2.106.0/gh_2.106.0_linux_amd64.tar.gz \
    && echo 'a476449fa9625413c54a3734eded62e9e480e49f421ff08e7f3b3879c059a033  gh_2.106.0_linux_amd64.tar.gz' | sha256sum --check --strict \
    && tar -xzf gh_2.106.0_linux_amd64.tar.gz gh_2.106.0_linux_amd64/bin/gh \
    && archive=betterleaks_2.0.0-rc.16_linux_x64.tar.gz \
    && GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 ./gh_2.106.0_linux_amd64/bin/gh \
       release download v2.0.0-rc.16 --repo betterleaks/betterleaks \
       --pattern checksums.txt --pattern "$archive" \
    && echo '2fefbf5fb056a59a82c73988fbf2df8609cfa63314e7b2328fedda417def55da  checksums.txt' | sha256sum --check --strict \
    && expected=13ee803f2e3ce33708937ac8e881979a1c4b935c8fec919c681ef380f429d3bd \
    && test "$(awk -v asset="$archive" '$2 == asset {print $1}' checksums.txt)" = "$expected" \
    && printf '%s  %s\n' "$expected" "$archive" | sha256sum --check --strict \
    && mkdir -p /opt/betterleaks \
    && tar -xzf "$archive" -C /opt/betterleaks \
    && test "$(/opt/betterleaks/betterleaks --version)" = 2.0.0-rc.16

FROM runtime-base AS runtime
COPY --from=harnesses /opt/ /opt/
COPY --from=harnesses /usr/local/bin/ /usr/local/bin/
COPY --from=antigravity /opt/agy/ /opt/agy/
COPY --from=scanner /opt/betterleaks/ /opt/betterleaks/
COPY --from=build /target/debug/swarm /usr/local/bin/swarm
RUN ln -s /opt/agy/antigravity /usr/local/bin/agy \
    && ln -s /opt/betterleaks/betterleaks /usr/local/bin/betterleaks \
    && useradd --uid 10001 --create-home swarm \
    && install -d -m 0700 -o 10001 -g 10001 /data /workspace \
       /home/swarm/.codex /home/swarm/.claude /home/swarm/.local \
       /home/swarm/.local/share /home/swarm/.local/share/opencode
ENV HOME=/home/swarm ELIOT_HOME=/data DISABLE_AUTOUPDATER=1
WORKDIR /workspace
VOLUME ["/data"]
USER 10001:10001
STOPSIGNAL SIGINT
ENTRYPOINT ["swarm"]
CMD ["daemon", "--container-supervisor"]
