FROM docker.io/library/rust:1.89-trixie@sha256:57407b378b2b6e07b48a6135a20c87cc22ea6e249c0acf6cb1833ead3cf116e9 AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo test --release --locked && cargo build --release --locked

FROM docker.io/library/debian:trixie-slim
COPY --from=build /build/target/release/syncbench /syncbench
ENTRYPOINT ["/syncbench"]
