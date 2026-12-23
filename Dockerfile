# syntax=docker/dockerfile:1
FROM rust:1.100.1-slim-bookworm AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && rm -rf /var/lib/apt/lists/*
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY crates crates
COPY migrations migrations
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin candlewire && cp target/release/candlewire /candlewire

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home candlewire
COPY --from=build /candlewire /usr/local/bin/candlewire
USER 10001
ENV CANDLEWIRE_LISTEN=0.0.0.0:3350
EXPOSE 3350
HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=3 CMD ["candlewire", "--healthcheck"]
ENTRYPOINT ["candlewire"]
