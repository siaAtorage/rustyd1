FROM rust:1-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src

RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libz1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/RustyD1 /app/RustyD1
COPY --from=builder /build/target/release/rustyd1 /app/rustyd1
COPY config.json /app/config.json

WORKDIR /app

RUN mkdir -p /app/data

EXPOSE 3000

ENV PORT=3000

CMD ["/app/RustyD1"]
