FROM rust:latest AS builder
WORKDIR /usr/src/piebot

# Build toolchain dependencies:
#  - libssl-dev + pkg-config: `openssl-sys` (pulled in via livekit's
#    `native-tls`, the TLS path chosen to keep rustls single-provider) builds
#    OpenSSL from source and needs headers + pkg-config.
#  - curl/xz-utils: fetch and unpack the pinned LLVM toolchain below.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl xz-utils libssl-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

# webrtc-sys (LiveKit) requires a modern clang: its build.rs compiles the C++
# shims against WebRTC's hermetic libc++, and the crate explicitly requires
# clang rather than gcc (see webrtc-sys-build CHANGELOG). The clang shipped
# with the base image is too old, so install the official prebuilt LLVM
# tarball, pinned for determinism. LLVM >= 22 no longer publishes the classic
# `clang+llvm-<ver>-x86_64-linux-gnu-ubuntu-*` release; the generic
# `LLVM-<ver>-Linux-X64.tar.xz` CMake-install tarball is the supported form.
# The extracted clang binaries are statically linked apart from their private
# libs (RUNPATH $ORIGIN/../lib), so no LD_LIBRARY_PATH is required.
ARG LLVM_VERSION=22.1.0
RUN curl -fsSL -o /tmp/llvm.tar.xz \
        "https://github.com/llvm/llvm-project/releases/download/llvmorg-${LLVM_VERSION}/LLVM-${LLVM_VERSION}-Linux-X64.tar.xz" \
    && mkdir -p /opt/llvm \
    && tar -xJf /tmp/llvm.tar.xz -C /opt/llvm --strip-components=1 \
        "LLVM-${LLVM_VERSION}-Linux-X64/bin" \
        "LLVM-${LLVM_VERSION}-Linux-X64/libexec" \
    && rm /tmp/llvm.tar.xz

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
# --locked keeps dependency versions deterministic (Cargo.lock is tracked).
RUN cargo build --release --locked

FROM debian:trixie-slim AS runtime

# libssl3 is the runtime counterpart of the native-tls (openssl-sys) link.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/release/piebot /usr/local/bin/piebot
CMD ["piebot"]
