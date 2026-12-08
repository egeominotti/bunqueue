FROM oven/bun:1.4.5-alpine

WORKDIR /app

COPY package.json bun.lock tsconfig.json tsconfig.build.json ./
RUN bun install --frozen-lockfile --ignore-scripts

COPY src ./src
COPY scripts/build-lib.ts ./scripts/build-lib.ts
COPY scripts/lib ./scripts/lib
RUN bun run build:lib

COPY examples/postgres-multibroker ./examples/postgres-multibroker

ENTRYPOINT ["bun", "run", "examples/postgres-multibroker/run.ts"]
CMD ["all"]
