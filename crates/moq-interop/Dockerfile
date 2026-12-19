# syntax=docker/dockerfile:1
# moqqy's images for the MoQ interop runner
# (https://github.com/englishm/moq-interop-runner). Build from the
# repository root:
#
#   docker build -f crates/moq-interop/Dockerfile --target client -t moqqy-test-client .
#   docker build -f crates/moq-interop/Dockerfile --target relay  -t moqqy-relay .
#
# The client is built from crates/moq-interop and the relay from
# crates/moqqy-service.
#
# Both are built with quinn and quiche. The client uses quinn unless
# MOQQY_BACKEND=quiche; the relay uses quinn.

FROM rust:1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends cmake clang \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY . .
RUN cargo build --release --features quinn,quiche \
        -p moq-interop -p moqqy-service

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# The runner's test client: reads RELAY_URL, TESTCASE, TLS_DISABLE_VERIFY and
# VERBOSE, prints TAP version 14.
FROM runtime AS client
COPY --from=builder /build/target/release/moqqy-test-client /usr/local/bin/
ENTRYPOINT ["moqqy-test-client"]

# The runner's relay: listens on MOQT_PORT (4443) for raw QUIC and
# WebTransport, with the runner's certificate in /certs.
FROM runtime AS relay
COPY --from=builder /build/target/release/moqqy-relay /usr/local/bin/
COPY crates/moq-interop/relay-entrypoint.sh /usr/local/bin/
EXPOSE 4443/udp
ENTRYPOINT ["relay-entrypoint.sh"]
