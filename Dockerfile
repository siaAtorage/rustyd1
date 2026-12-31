# Stage 1: Build the Rust binary
FROM rust:1.27.5-slim AS builder

WORKDIR /build

# Install musl toolchain for static linking
RUN apt-get update && apt-get install -y --no-install-recommends \
    musl-tools \
    && rm -rf /var/lib/apt/lists/*

RUN rustup target add x86_64-unknown-linux-musl

# Copy dependency files first for better layer caching
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs
RUN cargo build --release --target x86_64-unknown-linux-musl 2>/dev/null || true

# Copy actual source and build
COPY src ./src
RUN touch src/main.rs && \
    cargo build --release --target x86_64-unknown-linux-musl

# Stage 2: Scratch runtime image (0 MB base)
FROM scratch

# Copy CA certificates for any outbound TLS (if needed)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Copy the statically-linked binary
COPY --from=builder /build/target/x86_64-unknown-linux-musl/release/RustyD1 /app/RustyD1

WORKDIR /app

EXPOSE 3000

ENV PORT=3000

CMD ["/app/RustyD1"]
