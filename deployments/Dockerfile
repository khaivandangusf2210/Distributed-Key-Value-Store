# syntax=docker/dockerfile:1.7

FROM golang:1.22 AS build

WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -o /out/server ./cmd/server && \
    go build -o /out/kvctl ./cmd/kvctl

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build /out/server /usr/local/bin/server
COPY --from=build /out/kvctl /usr/local/bin/kvctl
COPY configs/cluster.yaml /app/configs/cluster.yaml

ENTRYPOINT ["server"]
