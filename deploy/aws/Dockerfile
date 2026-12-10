# Host image: one tenant per Lambda MicroVM (or many tenants per Fargate task / EC2 instance).
# Build from the repo root:  docker build -f deploy/aws/Dockerfile -t pglite-s3-host .
FROM oven/bun:1
WORKDIR /app
COPY package.json package-lock.json* bun.lock* ./
# --ignore-scripts: the Workers WASM build (prepare) is not needed; the host runs stock PGlite.
RUN bun install --production --ignore-scripts
COPY tsconfig.json ./
COPY src ./src
ENV PORT=8080 \
    PGLITE_MICROVM=1 \
    PGLITE_JOURNAL=append
EXPOSE 8080
CMD ["bun", "src/node/main.ts", "host"]
