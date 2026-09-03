.PHONY: build test lint fmt tidy-check

GO ?= go
GO_ENV := GOWORK=off GOFLAGS=-mod=readonly

build:
	$(GO_ENV) $(GO) build ./...

test:
	$(GO_ENV) $(GO) test ./... -race -count=1

lint:
	$(GO_ENV) $(GO) vet ./...

fmt:
	gofmt -w .

tidy-check:
	GOWORK=off $(GO) mod tidy -diff
