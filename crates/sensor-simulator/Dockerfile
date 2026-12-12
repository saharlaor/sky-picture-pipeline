FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/transform-engine/Cargo.toml crates/transform-engine/
COPY crates/transform-engine/src/lib.rs crates/transform-engine/src/lib.rs
COPY crates/sensor-simulator/Cargo.toml crates/sensor-simulator/
COPY crates/sensor-simulator/src crates/sensor-simulator/src
RUN cargo build --locked --release -p sensor-simulator

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/sensor-simulator /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["sensor-simulator"]
