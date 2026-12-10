# Same host as the root Dockerfile, but runs as root: Fly mounts volumes owned by root, and the
# Machine is its own VM.
FROM oven/bun:1
WORKDIR /app
COPY package.json bun.lock* package-lock.json* ./
RUN bun install --production --ignore-scripts
COPY tsconfig.json ./
COPY src ./src
ENV PORT=8080 \
    PGLITE_DATA_DIR=/data
EXPOSE 8080
CMD ["bun", "src/node/main.ts", "host"]
