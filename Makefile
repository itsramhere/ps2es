POSTGRES_PORT      ?= 5432
KAFKA_PORT         ?= 9092
CONNECT_PORT       ?= 8083
ELASTICSEARCH_PORT ?= 9200
export POSTGRES_PORT KAFKA_PORT CONNECT_PORT ELASTICSEARCH_PORT

DATABASE_URL      ?= postgres://postgres:postgres@127.0.0.1:$(POSTGRES_PORT)/catalog?sslmode=disable
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT)
ELASTICSEARCH_URL ?= http://127.0.0.1:$(ELASTICSEARCH_PORT)
export DATABASE_URL KAFKA_BROKERS ELASTICSEARCH_URL

COMPOSE := docker compose -f deploy/docker-compose.yml

# Extra flags for load, index, reconcile or reindex, e.g. make load ARGS="-rate 500 -duration 1m"
ARGS ?=

.PHONY: up down clean load index reconcile reindex test smoke integration

up: ## Start the stack and wait until the connector is streaming
	$(COMPOSE) up -d --wait --wait-timeout 300
	./deploy/setup-cdc.sh

down: ## Stop the stack, keeping data
	$(COMPOSE) down

clean: ## Stop the stack and delete its data
	$(COMPOSE) down --volumes --remove-orphans

load: ## Run the load generator
	go run ./cmd/loadgen $(ARGS)

index: ## Run the indexer until interrupted
	go run ./cmd/indexer $(ARGS)

reconcile: ## Compare Elasticsearch with Postgres; ARGS="-repair" also repairs
	go run ./cmd/reconciler $(ARGS)

reindex: ## Build or switch to another index, e.g. ARGS="build -index products_v2"
	go run ./cmd/reindexer $(ARGS)

test: ## Unit tests (no stack needed)
	go test ./...

smoke: ## End-to-end check against the running stack
	go test -tags smoke -count=1 -v ./test

integration: ## Indexer, reconciler and reindexer tests against the running stack
	go test -tags integration -count=1 -v ./test
