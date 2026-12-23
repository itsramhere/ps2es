POSTGRES_PORT      ?= 5432
KAFKA_PORT         ?= 9092
CONNECT_PORT       ?= 8083
ELASTICSEARCH_PORT ?= 9200
PROMETHEUS_PORT    ?= 9090
GRAFANA_PORT       ?= 3000
export POSTGRES_PORT KAFKA_PORT CONNECT_PORT ELASTICSEARCH_PORT PROMETHEUS_PORT GRAFANA_PORT

DATABASE_URL      ?= postgres://postgres:postgres@127.0.0.1:$(POSTGRES_PORT)/catalog?sslmode=disable
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT)
ELASTICSEARCH_URL ?= http://127.0.0.1:$(ELASTICSEARCH_PORT)
export DATABASE_URL KAFKA_BROKERS ELASTICSEARCH_URL

COMPOSE := docker compose -f deploy/docker-compose.yml

# On Linux, containers need the host's network to reach the indexers' metrics.
# With Docker Desktop they do not, so say "make monitoring HOST_NETWORK=" in WSL.
HOST_NETWORK ?= $(filter Linux,$(shell uname))
COMPOSE_ALL := $(COMPOSE) -f deploy/monitoring.yml $(if $(HOST_NETWORK),-f deploy/monitoring.linux.yml)
PROMETHEUS_IMAGE = $(shell $(COMPOSE_ALL) config --images prometheus)

# Extra flags for load, index, fanout, reconcile, recover or reindex, e.g. make load ARGS="-rate 500 -duration 1m"
ARGS ?=

.PHONY: up recover down clean monitoring load index fanout reconcile reindex test test-alerts smoke integration faults bench

up: ## Start the stack and wait until the connector is streaming
	COMPOSE_IGNORE_ORPHANS=true $(COMPOSE) up -d --wait --wait-timeout 300
	./deploy/setup-cdc.sh

recover: ## Replace a lost replication slot and repair the index; deletes nothing
	./deploy/setup-cdc.sh --recover
	go run ./cmd/reconciler -repair $(ARGS)

down: ## Stop the stack and its monitoring, keeping data
	$(COMPOSE_ALL) down

clean: ## Stop the stack and its monitoring, and delete their data
	$(COMPOSE_ALL) down --volumes --remove-orphans

monitoring: ## Start Prometheus and Grafana for the running stack
	$(COMPOSE_ALL) up -d --no-deps --wait --wait-timeout 120 kafka-exporter postgres-exporter prometheus grafana
	$(COMPOSE_ALL) kill --signal HUP prometheus # reads changed rules
	@echo "dashboard: http://localhost:$(GRAFANA_PORT)   alerts: http://localhost:$(PROMETHEUS_PORT)/alerts"

load: ## Run the load generator
	go run ./cmd/loadgen $(ARGS)

index: ## Run the indexer until interrupted
	go run ./cmd/indexer $(ARGS)

fanout: ## Pass changes of categories and brands on to their products until interrupted
	go run ./cmd/fanout $(ARGS)

reconcile: ## Compare Elasticsearch with Postgres; ARGS="-repair" also repairs
	go run ./cmd/reconciler $(ARGS)

reindex: ## Build or switch to another index, e.g. ARGS="build -index products_v2"
	go run ./cmd/reindexer $(ARGS)

test: ## Unit tests (no stack needed)
	go test ./...

test-alerts: ## Check the alert rules and run their unit tests (no stack needed)
	docker run --rm -v "$(CURDIR)/deploy/monitoring/prometheus:/rules:ro" --entrypoint promtool $(PROMETHEUS_IMAGE) \
		check config /rules/prometheus.yml
	docker run --rm -v "$(CURDIR)/deploy/monitoring/prometheus:/rules:ro" --entrypoint promtool $(PROMETHEUS_IMAGE) \
		test rules /rules/alerts_test.yml

smoke: ## End-to-end check against the running stack
	go test -tags smoke -count=1 -v ./test

integration: ## Indexer, reconciler and reindexer tests against the running stack
	go test -tags integration -count=1 -v -timeout 30m ./test

faults: monitoring ## Kill and restart each part of the stack under load; stops its containers
	go test -tags faults -count=1 -v -timeout 90m ./test $(ARGS); status=$$?; $(MAKE) up && exit $$status

bench: ## Throughput and delay; ARGS="-args -quick" for a short run
	go test -tags bench -count=1 -v -timeout 4h ./test $(ARGS)
