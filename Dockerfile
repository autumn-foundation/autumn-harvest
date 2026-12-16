# Worker image (issue #1989). docs/adr/0006-worker-container-image.md has the
# decision.
#
# The image holds the `harvest` CLI, `harvest-replay` and the reference
# `standalone-runner`. It holds no user workflow. To ship your own worker,
# copy your binary into this image and set `CMD`.
#
# Dependabot updates each digest. `cargo xtask audit worker-image-contract`
# checks that the build image matches rust-toolchain.toml.

FROM rust:1.99.1-bookworm@sha256:e12566d5abc17a0da741628782cdb504b68b8961f5bfcf677936bf3e8b32de29 AS build
# rust-toolchain.toml also asks for rustfmt and clippy. The build uses
# neither, so name the toolchain here and skip that download.
ENV RUSTUP_TOOLCHAIN=1.99.1 \
    CARGO_TERM_COLOR=never
RUN cargo install cargo-auditable --version 0.7.7 --locked
WORKDIR /src
COPY . .
# `cargo auditable` embeds the dependency list, so `cargo audit bin` can scan
# a binary from the image. Two builds keep the features of each package
# apart, so the CLI matches the release archive. The cache mounts stay on the
# builder host. The lock keeps a parallel build out of the target directory.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo auditable build --release --locked -p autumn-harvest-cli \
    && cargo auditable build --release --locked -p standalone-runner \
    && mkdir -p /out \
    && cp target/release/harvest target/release/harvest-replay \
        target/release/standalone-runner /out/

# glibc, libgcc and CA certificates. No shell, no package manager.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/autumn-foundation/autumn-harvest" \
      org.opencontainers.image.description="Harvest CLI and reference standalone worker" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=build /out/harvest /out/harvest-replay /out/standalone-runner /usr/local/bin/
# `harvest migrate run --include-dir` reads these. The binary embeds only the
# core migrations.
COPY crates/autumn-harvest-plugin/migrations/harvest /usr/share/autumn-harvest/migrations/harvest
# The runner binds to localhost by default. A pod must accept probe traffic.
ENV STANDALONE_RUNNER_ADDR=0.0.0.0:8082
USER 65532:65532
EXPOSE 8082
CMD ["standalone-runner"]
