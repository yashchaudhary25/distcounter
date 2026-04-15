.PHONY: build test test-race cover tidy run clean

BIN := bin/node

build:
	go build -o $(BIN) ./cmd/node

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

cover:
	go test ./internal/... -cover

cover-html:
	go test ./internal/... -coverprofile=coverage.out
	go tool cover -html=coverage.out -o coverage.html
	@echo "wrote coverage.html"

tidy:
	go mod tidy

run:
	go run ./cmd/node --addr=localhost:8081

clean:
	rm -rf bin coverage.out coverage.html
