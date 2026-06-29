FROM rust:1.96-trixie AS builder
WORKDIR /app
COPY . .
RUN apt update \
    && apt install -y pkg-config libssl-dev cmake libcurl4-openssl-dev
RUN cargo build --release

FROM debian:trixie-slim AS runtime
RUN apt-get update \
    && apt-get install -y libcurl4 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/rust-kafka-client .
CMD ["./rust-kafka-client"]
