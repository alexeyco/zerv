.DEFAULT_GOAL := help

.PHONY: help
help: ## List available targets
	@awk 'BEGIN {FS = ":.*## "} /^[A-Za-z0-9_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## Go checks

.PHONY: test
test: ## Run tests and examples
	go test ./...

.PHONY: race
race: ## Run tests with the race detector
	go test -race ./...

.PHONY: build
build: ## Build the library
	go build ./...

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...

.PHONY: fmt
fmt: ## Format Go files
	golangci-lint fmt ./...

.PHONY: fmt-check
fmt-check: ## Check Go formatting
	golangci-lint fmt --diff ./...

.PHONY: cover
cover: ## Produce coverage.out for Coveralls
	go test -coverprofile=coverage.out ./...

## Specifications

.PHONY: spec-check
spec-check: ## Verify the specification format
	node scripts/spec-check.mjs

## Markdown

.PHONY: format
format: ## Rewrite Markdown files with Prettier
	prettier --write "**/*.md"

.PHONY: format-check
format-check: ## Verify Markdown formatting
	prettier --check "**/*.md"

## Aggregates

.PHONY: check
check: test race build lint fmt-check spec-check format-check ## Run every local gate
	@echo "check: all gates passed"
