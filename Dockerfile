# syntax=docker/dockerfile:1.7
# One image, three binaries (sink, simulator, live-api). Built on Linux so librdkafka compiles without
# any Windows toolchain; the same image runs locally and on AWS (ECS/EC2).

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# Cache mounts keep the crate registry and compiled deps between builds (much faster rebuilds).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin sink --bin simulator --bin live-api \
 && mkdir -p /out && cp target/release/sink target/release/simulator target/release/live-api /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 10001 --create-home app \
 && mkdir -p /data/lake && chown app /data/lake
COPY --from=build /out/ /usr/local/bin/
USER app
EXPOSE 9100 8080
