# Bun host: serves any number of tenants over the same HTTP API as the Worker.
#   docker build -t pglite-s3 .
#   docker run -p 8080:8080 -e PGLITE_TOKEN=dev-token -v pglite-data:/data pglite-s3
# Runs stock PGlite from npm, so the Workers WASM build (build:wasm) is not needed.
# For one tenant per Lambda MicroVM use deploy/aws/Dockerfile instead.
FROM oven/bun:1
WORKDIR /app
COPY package.json bun.lock* package-lock.json* ./
RUN bun install --production --ignore-scripts
COPY tsconfig.json ./
COPY src ./src
RUN mkdir -p /data && chown bun:bun /data
USER bun
ENV PORT=8080 \
    PGLITE_DATA_DIR=/data
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
  CMD bun -e "fetch('http://127.0.0.1:' + (process.env.PORT ?? 8080) + '/healthz').then(r => process.exit(r.ok ? 0 : 1), () => process.exit(1))"
CMD ["bun", "src/node/main.ts", "host"]
