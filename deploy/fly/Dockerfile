# syntax=docker/dockerfile:1.7
FROM rust:1.99-bookworm@sha256:59037199c44290f2befcdd58dcc540164763fc296950255aaefeef096a1866b0 AS builder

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

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates libcurl4 libssl3 \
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
