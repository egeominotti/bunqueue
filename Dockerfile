# syntax=docker/dockerfile:1
ARG VARIANT=alpine

FROM oven/bun:1.5.0-alpine AS builder-base-alpine
FROM oven/bun:1.5.0 AS builder-base-debian
FROM oven/bun:1.5.0 AS builder-base-slim
FROM oven/bun:1.5.0 AS builder-base-distroless

FROM builder-base-${VARIANT} AS builder
WORKDIR /app
COPY package.json bun.lock ./
# Development tools exist only in this build stage.
RUN bun install --frozen-lockfile --ignore-scripts
COPY src/ ./src/
COPY tsconfig.json ./
# The image holds src/ only: type-check it (bun run typecheck also checks the test tree).
RUN bun check --no-script
# Native AOT build (CI builds amd64 and arm64 natively; --aot cannot cross-compile).
# --aot-allow-code-from-disk keeps dynamic bunqueue.config.* imports working;
# --compile-autoload-dotenv preserves pre-AOT .env autoloading behavior.
RUN bun compile --no-script --aot-allow-code-from-disk --compile-autoload-dotenv src/main.ts --outfile bunqueue
RUN mkdir /app/data

FROM alpine:3.22 AS alpine-base
RUN apk add --no-cache ca-certificates libgcc libstdc++

FROM debian:trixie AS debian-base
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

FROM debian:trixie-slim AS slim-base
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

FROM gcr.io/distroless/cc-debian13:nonroot AS distroless-base

FROM ${VARIANT}-base AS production
WORKDIR /app
COPY --from=builder --chown=1001:1001 /app/bunqueue /app/bunqueue
COPY --from=builder --chown=1001:1001 /app/data /app/data
USER 1001:1001
ENV TCP_PORT=6789 HTTP_PORT=6790 DATA_PATH=/app/data/bunqueue.db NODE_ENV=production
EXPOSE 6789 6790
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD ["/app/bunqueue", "healthcheck"]
VOLUME ["/app/data"]
ENTRYPOINT ["/app/bunqueue"]
