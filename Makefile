PROTO_FILES := proto/kv.proto proto/raft.proto proto/admin.proto

.PHONY: proto build test lint up down

proto:
	bash scripts/proto.sh

build:
	go build ./cmd/server ./cmd/kvctl

test:
	go test ./...

lint:
	go test ./...

up:
	docker compose -f deployments/docker-compose.yml up --build

down:
	docker compose -f deployments/docker-compose.yml down -v
