FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.source="https://github.com/cienvita/otelmini" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"
COPY --from=build /src/target/release/otelmini /usr/local/bin/otelmini
EXPOSE 4317 4318 4319
# otelmini exits on SIGINT; without this `docker stop` waits for the kill.
STOPSIGNAL SIGINT
# Senders are outside the container, so listen on every address.
ENV OTELMINI_BIND=0.0.0.0
ENTRYPOINT ["/usr/local/bin/otelmini"]
