FROM rust:1.96-bookworm AS builder

WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release -p document-updater

FROM debian:bookworm-slim

RUN useradd --system --create-home --uid 1000 overleaf
WORKDIR /app
COPY --from=builder /workspace/target/release/document-updater /usr/local/bin/document-updater

USER overleaf
ENV RUST_LOG=info
CMD ["document-updater"]
