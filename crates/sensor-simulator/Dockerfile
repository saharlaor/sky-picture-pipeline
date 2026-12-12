FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo build --locked --release -p sensor-simulator

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/sensor-simulator /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["sensor-simulator"]
