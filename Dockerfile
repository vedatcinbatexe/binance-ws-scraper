# ─── Stage 1: Builder ─────────────────────────────────────────────────────────
FROM rust:1.78-slim AS builder

# Install system deps
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Cache dependencies first
COPY Cargo.toml Cargo.lock* ./
RUN mkdir src && echo "fn main() {}" > src/main.rs
RUN cargo build --release
RUN rm -rf src

# Build the real binary
COPY src ./src
RUN touch src/main.rs && cargo build --release

# ─── Stage 2: Runtime ─────────────────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/target/release/binance-ws-scraper .

ENV HOST=0.0.0.0
ENV PORT=8080
ENV RUST_LOG=info,binance_ws_scraper=debug
ENV MAX_WS_CONNECTIONS=500

EXPOSE 8080

CMD ["./binance-ws-scraper"]