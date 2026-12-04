VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio-labs/conduit-connector-redis.version=${VERSION}'" -o conduit-connector-redis cmd/connector/main.go

# Address of the real Redis server the acceptance and integration tests use.
# `make up` starts one (redis:7) with docker compose.
REDIS_ADDR ?= localhost:6379
# Container of that server, for the tests that restart it.
REDIS_CONTAINER ?= $(shell docker compose -f test/docker-compose.yml ps -q redis 2>/dev/null)

.PHONY: test
test:
	REDIS_ADDR=$(REDIS_ADDR) REDIS_CONTAINER=$(REDIS_CONTAINER) go test $(GOTEST_FLAGS) -race ./...

.PHONY: up
up:
	docker compose -f test/docker-compose.yml up --quiet-pull -d --wait

.PHONY: down
down:
	docker compose -f test/docker-compose.yml down -v

.PHONY: lint
lint:
	golangci-lint run

.PHONY: generate
generate:
	go generate ./...

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy
