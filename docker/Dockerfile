# Multi-stage build of strata-server.
# Build from the repo root: docker build -f docker/Dockerfile -t strata-server .
FROM rust:1-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p strata-server

FROM debian:stable-slim
RUN useradd --system --uid 10001 strata
COPY --from=build /src/target/release/strata-server /usr/local/bin/strata-server
USER strata
EXPOSE 8080
ENTRYPOINT ["strata-server"]
