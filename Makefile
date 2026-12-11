# All targets are thin wrappers, so CI and people run the same commands.
DSN ?= postgres://recon:recon@localhost:5432/recon?sslmode=disable
GOOSE = go run github.com/pressly/goose/v3/cmd/goose@latest

.PHONY: help deps demo test test-integration lint build up up-obs down migrate rename

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

deps: ## Tidy go.mod and go.sum after changing imports
	go mod tidy

demo: ## Run the whole pipeline in memory on testdata/demo (no Kafka, no PostgreSQL)
	go run ./cmd/recon-demo

test: ## Unit and end-to-end tests with the race detector
	go test -race -count=1 ./...

test-integration: ## Adapter tests against real Kafka and PostgreSQL in Docker (testcontainers)
	go test -race -count=1 -tags integration ./internal/adapter/...

lint: ## gofmt and go vet
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	go vet ./...
	go vet -tags integration ./...

build: ## Build both binaries into ./bin
	go build -o bin/ ./cmd/...

up: ## Start Kafka and PostgreSQL locally
	docker compose -f deploy/docker-compose.yml up -d --wait

up-obs: ## Also start the collector and Grafana (http://localhost:3000)
	docker compose -f deploy/docker-compose.yml --profile observability up -d --wait

down: ## Stop local infrastructure and delete its data
	docker compose -f deploy/docker-compose.yml --profile observability down -v

migrate: ## Apply database migrations
	$(GOOSE) -dir migrations postgres "$(DSN)" up

rename: ## Change the module path: make rename MODULE=github.com/you/recon
	@test -n "$(MODULE)" || (echo "usage: make rename MODULE=github.com/you/recon"; exit 1)
	grep -rl 'example.com/recon' --include='*.go' --include='go.mod' . | xargs sed -i.bak 's#example.com/recon#$(MODULE)#g'
	find . -name '*.bak' -delete
