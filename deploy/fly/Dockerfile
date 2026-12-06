# syntax=docker/dockerfile:1.7
FROM rust:1.100-bookworm@sha256:49b7b30d7c9511319995d1d5f6ad7a1859588064d6d8cb67dac487c548d71d86 AS builder

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    clang \
    cmake \
    curl \
    git \
    libssl-dev \
    ninja-build \
    perl \
    pkg-config \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY packages/dd-vite/src/shims ./packages/dd-vite/src/shims

# Scriptw's build-time compilers read the exported Intl pack and native image.
RUN --mount=type=cache,id=dd-cargo-registry,target=/usr/local/cargo/registry \
  --mount=type=cache,id=dd-cargo-git,target=/usr/local/cargo/git \
  --mount=type=cache,id=dd-cargo-target,target=/workspace/target \
  mkdir -p /workspace/target/dist/assets /out/assets \
  && WTIME_TARGET_CPU=x86-64-v3 \
     SCRIPTW_EXPORT_ASSETS_DIR=/workspace/target/dist/assets \
     SCRIPTW_INTL_DATA_PATH=/workspace/target/dist/assets/intl-data.pack \
     SCRIPTW_RUNTIME_NATIVE_PATH=/workspace/target/dist/assets/scriptw-runtime.so \
     DD_EXPORT_ASSETS_DIR=/workspace/target/dist/assets \
     cargo build --locked --profile dist \
     -p dd_server \
     -p dd_init \
     --no-default-features \
     --features dd_server/websocket,dd_server/otel,dd_server/external-assets \
  && cp /workspace/target/dist/dd_init /workspace/target/dist/dd_server /out/ \
  && cp /workspace/target/dist/assets/bootstrap.wtmn \
        /workspace/target/dist/assets/scriptw-runtime.so \
        /workspace/target/dist/assets/intl-data.pack \
        /out/assets/

FROM gcr.io/distroless/cc-debian12@sha256:a90cf0f046efb32466b38b0972fef3a95e7c580e392e79ff1b7ac08c15fed0bc AS runtime

WORKDIR /app
ENV BIND_PUBLIC_ADDR=0.0.0.0:8080
ENV BIND_PRIVATE_ADDR=[::]:8081
ENV PUBLIC_BASE_DOMAIN=example.com
ENV RUST_LOG=info
ENV DD_ASSETS_DIR=/app/assets

VOLUME ["/app/store"]

COPY --from=builder --chown=0:0 /out/assets /app/assets
COPY --from=builder --chown=0:0 /out/dd_init /app/dd_init
COPY --from=builder --chown=0:0 /out/dd_server /app/dd_server

EXPOSE 8080
USER 0:0
ENTRYPOINT ["/app/dd_init"]
CMD ["/app/dd_server"]
