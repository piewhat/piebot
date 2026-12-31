FROM rust:latest AS builder
WORKDIR /usr/src/piebot

# Build toolchain dependencies:
#  - libssl-dev + pkg-config: `openssl-sys` (the graph-wide TLS backend for
#    reqwest 0.12/0.13 and livekit's `native-tls`) builds OpenSSL from source
#    and needs headers + pkg-config. Only sqlx uses rustls (ring provider).
#  - curl/xz-utils: fetch and unpack the pinned LLVM toolchain below.
#  - unzip: unpack the pinned deno release below.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl xz-utils unzip libssl-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

# webrtc-sys (LiveKit) requires a modern clang: its build.rs compiles the C++
# shims against WebRTC's hermetic libc++, and the crate explicitly requires
# clang rather than gcc (see webrtc-sys-build CHANGELOG). The clang shipped
# with the base image is too old, so install the official prebuilt LLVM
# tarball, pinned for determinism. LLVM >= 22 no longer publishes the classic
# `clang+llvm-<ver>-x86_64-linux-gnu-ubuntu-*` release; the generic
# `LLVM-<ver>-Linux-X64.tar.xz` CMake-install tarball is the supported form.
# The extracted clang binaries are statically linked apart from their private
# libs (RUNPATH $ORIGIN/../lib), so no LD_LIBRARY_PATH is required. The `lib`
# directory is ALSO required for compilation, not just runtime: clang locates
# its resource headers (stddef.h etc.) under lib/clang/<ver>/include, and a
# bin+libexec-only extraction makes every C/C++ build script fail with
# "fatal error: 'stddef.h' file not found" (that was the aws-lc-sys failure).
ARG LLVM_VERSION=22.1.0
RUN curl -fsSL -o /tmp/llvm.tar.xz \
        "https://github.com/llvm/llvm-project/releases/download/llvmorg-${LLVM_VERSION}/LLVM-${LLVM_VERSION}-Linux-X64.tar.xz" \
    && mkdir -p /opt/llvm \
    && tar -xJf /tmp/llvm.tar.xz -C /opt/llvm --strip-components=1 \
        "LLVM-${LLVM_VERSION}-Linux-X64/bin" \
        "LLVM-${LLVM_VERSION}-Linux-X64/lib" \
        "LLVM-${LLVM_VERSION}-Linux-X64/libexec" \
    && rm /tmp/llvm.tar.xz

# Fail fast with a clear diagnostic if the toolchain extraction is broken.
RUN /opt/llvm/bin/clang --version && /opt/llvm/bin/clang++ --version

# Media resolution tools, fetched here (the builder has curl) and copied into
# the runtime stage:
#  - yt-dlp standalone binary: resolves the direct googlevideo audio URL for a
#    YouTube video id (piebot runs `yt-dlp ... -g` per track).
#  - deno: the JavaScript runtime yt-dlp needs to solve YouTube's player
#    challenges. The official yt-dlp binary bundles the ejs challenge solver
#    scripts, so no extra npm/GitHub remote components are required.
ARG YTDLP_VERSION=2026.12.12
ARG DENO_VERSION=2.9.10
RUN curl -fsSL -o /opt/yt-dlp \
        "https://github.com/yt-dlp/yt-dlp/releases/download/${YTDLP_VERSION}/yt-dlp_linux" \
    && chmod 0755 /opt/yt-dlp \
    && curl -fsSL -o /tmp/deno.zip \
        "https://github.com/denoland/deno/releases/download/v${DENO_VERSION}/deno-x86_64-unknown-linux-gnu.zip" \
    && unzip -q /tmp/deno.zip -d /opt/deno \
    && chmod 0755 /opt/deno/deno \
    && rm /tmp/deno.zip \
    && /opt/yt-dlp --version && /opt/deno/deno --version

ENV CC=/opt/llvm/bin/clang \
    CXX=/opt/llvm/bin/clang++ \
    CARGO_TARGET_DIR=/build

# webrtc-sys probes pkg-config for glib-2.0 / gobject-2.0 / gio-2.0 and
# unwraps the result, so the probe must succeed. It only needs the *headers*,
# and webrtc-sys already adds the real include dirs itself (add_gio_headers
# points at the glib headers inside the downloaded WebRTC sysroot), so the
# .pc files are deliberately empty header-less stubs — no host-specific
# paths, fully reproducible.
RUN mkdir -p /opt/pc-stubs \
    && for lib in glib-2.0 gobject-2.0 gio-2.0; do \
        printf 'Name: %s\nDescription: headers-only stub for the webrtc-sys pkg-config probe (piebot image)\nVersion: 2.0\n' "$lib" \
            > "/opt/pc-stubs/$lib.pc"; \
    done
ENV PKG_CONFIG_PATH=/opt/pc-stubs

# .dockerignore keeps the context clean: no target/, .build-deps/, or .env.
COPY . .

# Compile only: `cargo install --path .` refuses to install a package without
# a version constraint, so the runtime stage copies the binary from here.
# The lavalink-rs dependency is new to this branch. Cargo resolves it and
# updates Cargo.lock during the image build; run `cargo check` locally and
# commit the resulting lockfile after validating the selected dependency graph.
RUN cargo build --release

FROM debian:trixie-slim AS runtime

# libssl3 is the runtime counterpart of the native-tls (openssl-sys) link;
# ffmpeg decodes the compressed media; yt-dlp + deno resolve the stream URL.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/yt-dlp /usr/local/bin/yt-dlp
COPY --from=builder /opt/deno/deno /usr/local/bin/deno
# The runtime stage runs as root, so the copied yt-dlp and /usr/local/bin are
# already root-owned and writable; `yt-dlp -U` (self-update at startup and
# every 12 h) replaces the binary in place, writing `<path>.new` in the same
# directory before renaming it over the old file. Both the file and its
# directory must be writable or the update exits 100. Make that ownership
# explicit here so the update keeps working without rebuilding the image (and
# so a deployment that later switches to a non-root USER only needs to chown
# /usr/local/bin to that user, not change the updater).
RUN chown root:root /usr/local/bin /usr/local/bin/yt-dlp \
    && chmod 0755 /usr/local/bin /usr/local/bin/yt-dlp

# Media disk cache: every downloaded track is moved here keyed by YouTube
# video id, and later plays of the same track (e.g. a saved playlist) reuse it
# without running yt-dlp or downloading again. It is deliberately NOT the
# temp download directory (`/tmp/piebot-media`), whose files are deleted when
# a track finishes or by the startup sweep. Declaring it a VOLUME keeps the
# cache across container re-creates (mount a named volume or host path to
# keep it across upgrades). Limits are configurable with
# MEDIA_CACHE_MAX_BYTES (default 2 GiB) and MEDIA_CACHE_MAX_AGE_DAYS
# (default 30); `MEDIA_CACHE_DIR` overrides the path.
ENV MEDIA_CACHE_DIR=/var/lib/piebot/media-cache
RUN mkdir -p /var/lib/piebot/media-cache
VOLUME /var/lib/piebot/media-cache

COPY --from=builder /build/release/piebot /usr/local/bin/piebot
CMD ["piebot"]
