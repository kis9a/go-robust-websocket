.PHONY: help test test-race test-verbose test-cover run build clean fmt lint

help:
	@echo "Available commands:"
	@echo "  make test        - Run all tests"
	@echo "  make test-race   - Run tests with race detector"
	@echo "  make test-verbose- Run tests with verbose output"
	@echo "  make test-cover  - Run tests with coverage report"
	@echo "  make run         - Run the example"
	@echo "  make build       - Build the example binary"
	@echo "  make fmt         - Format code"
	@echo "  make lint        - Run linter (requires golangci-lint)"
	@echo "  make clean       - Remove build artifacts"

test:
	go test ./...

test-race:
	go test -race ./...

test-verbose:
	go test -v ./...

test-cover:
	go test -cover ./...

run:
	go run cmd/main.go

build:
	go build -o bin/example cmd/main.go

fmt:
	go fmt ./...

lint:
	golangci-lint run

clean:
	rm -rf bin/
