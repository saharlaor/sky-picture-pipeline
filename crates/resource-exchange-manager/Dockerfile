FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo build --locked --release -p resource-exchange-manager

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/resource-exchange-manager /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["resource-exchange-manager"]
