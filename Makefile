BINARY_NAME=kaflag
VERSION?=dev
BUILD_DATE?=$(shell date -u +'%Y-%m-%dT%H:%M:%SZ')
REVISION?=$(shell git rev-parse HEAD 2>/dev/null || echo unknown)
APP=github.com/JoelShajan/kaflag/internal/app
LDFLAGS=-ldflags "-s -w -X $(APP).Version=$(VERSION) -X $(APP).BuildDate=$(BUILD_DATE) -X $(APP).Revision=$(REVISION)"
KAFLAG_TEST_BROKERS?=localhost:19092
KAFLAG_TEST_KIP848?=true

.PHONY: all build test vet bench integration integration-bench accuracy demo verify docker-build

all: vet test build

build:
	CGO_ENABLED=0 go build -trimpath $(LDFLAGS) -o bin/$(BINARY_NAME) ./cmd/kaflag

test:
	go test -race -cover ./...

vet:
	go vet ./...

bench:
	go test ./... -run '^$$' -bench . -benchmem -count 5

integration:
	docker compose up -d --wait kafka
	KAFLAG_TEST_BROKERS=$(KAFLAG_TEST_BROKERS) KAFLAG_TEST_KIP848=$(KAFLAG_TEST_KIP848) go test -tags integration -race -v -timeout 10m ./tests/integration

integration-bench:
	docker compose up -d --wait kafka
	KAFLAG_TEST_BROKERS=$(KAFLAG_TEST_BROKERS) go test -tags integration ./tests/integration -run '^$$' -bench . -benchmem -benchtime 10x -count 3 -timeout 10m

accuracy:
	@set -e; \
	stack="docker compose -p kaflag-accuracy -f compose.yaml -f tests/accuracy/compose.yaml"; \
	trap '$$stack down' EXIT; \
	$$stack up -d --build --wait kafka kaflag; \
	KAFLAG_TEST_BROKERS=localhost:19092 go test -tags integration,accuracy -count=1 -v -run '^TestLagAccuracy$$' -timeout 4m ./tests/integration

demo:
	docker compose --profile demo up -d --build

verify:
	go run ./cmd/kaflag-verify -duration 90s

docker-build:
	docker build --build-arg VERSION=$(VERSION) --build-arg BUILD_DATE=$(BUILD_DATE) --build-arg REVISION=$(REVISION) -t $(BINARY_NAME):$(VERSION) .
