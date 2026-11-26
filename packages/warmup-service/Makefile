.PHONY: build run-local test
build:
	go build -o bin/warmup-service ./cmd/server

run-local:
	go run ./cmd/server

test:
	go test -race ./internal/...
