# syntax=docker/dockerfile:1
# 国内构建可用：docker compose -f docker-compose.cn.yml up -d --build
ARG RUST_IMAGE=rust:1-alpine3.21
ARG RUNTIME_IMAGE=alpine:3.21
ARG CARGO_INDEX=sparse+https://index.crates.io/

FROM ${RUST_IMAGE} AS build
ARG VERSION=dev
ARG CARGO_INDEX
RUN apk add --no-cache build-base musl-dev ca-certificates
WORKDIR /src
RUN mkdir -p /usr/local/cargo \
    && if [ "$CARGO_INDEX" != "sparse+https://index.crates.io/" ]; then \
         printf '[source.crates-io]\nreplace-with = "mirror"\n[source.mirror]\nregistry = "%s"\n' "$CARGO_INDEX" > /usr/local/cargo/config.toml; \
       fi
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web ./web
COPY assets ./assets
ENV QSTRM_VERSION=${VERSION}
RUN cargo build --release --locked && strip target/release/quarkstrm

FROM ${RUNTIME_IMAGE}
RUN apk add --no-cache ca-certificates tzdata && mkdir -p /app/data /app/strm
COPY --from=build /src/target/release/quarkstrm /usr/local/bin/quarkstrm
WORKDIR /app
ENV QSTRM_PORT=28090 TZ=Asia/Shanghai QSTRM_DATA=/app/data QSTRM_STRM_DIR=/app/strm
EXPOSE 28090
VOLUME ["/app/data", "/app/strm"]
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s CMD wget -qO- http://127.0.0.1:28090/api/status || exit 1
ENTRYPOINT ["/usr/local/bin/quarkstrm"]
