# syntax=docker/dockerfile:1.7
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS builder

RUN apt-get update \
  && apt-get install -y --no-install-recommends build-essential ca-certificates clang curl git \
    libcurl4-openssl-dev libsqlite3-dev libbrotli-dev libzstd-dev zlib1g-dev libssl-dev pkg-config python3 \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY build.sh ./
COPY scripts/build-native.py scripts/native_units.py scripts/build-guest.py scripts/prepare-scriptw.py ./scripts/
COPY host/native ./host/native
COPY src ./src
RUN --mount=type=cache,target=/workspace/toolchain \
    --mount=type=cache,target=/workspace/out/native ./build.sh server

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates libcurl4t64 libssl3t64 libsqlite3-0 libbrotli1 libzstd1 zlib1g \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV BIND_PUBLIC_ADDR=0.0.0.0:8080
ENV BIND_PRIVATE_ADDR=[::]:8081
ENV PUBLIC_BASE_DOMAIN=example.com
ENV DD_DATA_DIR=/app/store

VOLUME ["/app/store"]

COPY --from=builder /workspace/out/dd_server /app/dd_server

EXPOSE 8080
USER 0:0
ENTRYPOINT ["/app/dd_server"]
