FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo build --locked --release -p sky-picture-manager

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/sky-picture-manager /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["sky-picture-manager"]
