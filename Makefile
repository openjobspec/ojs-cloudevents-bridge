.PHONY: build test lint fmt

build:
	go build ./...

test:
	go test ./... -race -count=1

lint:
	go vet ./...

fmt:
	gofmt -w .

