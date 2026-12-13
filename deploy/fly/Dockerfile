# syntax=docker/dockerfile:1.7
FROM rust:1.99-trixie@sha256:8a4e90c7946b74626488b1446f712c0fe0ed1a596cbd3d871684bc9c5433ae07 AS builder

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    cmake \
    curl \
    git \
    libcurl4-openssl-dev \
    libssl-dev \
    perl \
    pkg-config \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY Cargo.toml Cargo.lock build.sh ./
COPY host ./host
COPY src ./src

RUN --mount=type=cache,id=dd-cargo-registry,target=/usr/local/cargo/registry \
  --mount=type=cache,id=dd-cargo-git,target=/usr/local/cargo/git \
  --mount=type=cache,id=dd-cargo-target,target=/workspace/target \
  ./build.sh server \
  && mkdir -p /out \
  && cp /workspace/target/release/dd-host /out/dd-host \
  && cp /workspace/out/dd_server.wasm /out/dd_server.wasm \
  && cp /workspace/out/dd_server.wtaot /out/dd_server.wtaot \
  && cp /workspace/out/dd_server.wtaot.stamp /out/dd_server.wtaot.stamp

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates libcurl4t64 libssl3t64 \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV BIND_PUBLIC_ADDR=0.0.0.0:8080
ENV BIND_PRIVATE_ADDR=[::]:8081
ENV PUBLIC_BASE_DOMAIN=example.com
ENV DD_DATA_DIR=/app/store

VOLUME ["/app/store"]

COPY --from=builder --chown=0:0 /out/dd-host /app/dd-host
COPY --from=builder --chown=0:0 /out/dd_server.wasm /app/dd_server.wasm
COPY --from=builder --chown=0:0 /out/dd_server.wtaot /app/dd_server.wtaot
COPY --from=builder --chown=0:0 /out/dd_server.wtaot.stamp /app/dd_server.wtaot.stamp

EXPOSE 8080
USER 0:0
ENTRYPOINT ["/app/dd-host", "--cache", "/app/dd_server.wtaot", "/app/dd_server.wasm", "--"]
