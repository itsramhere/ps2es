POSTGRES_PORT      ?= 5432
KAFKA_PORT         ?= 9092
CONNECT_PORT       ?= 8083
ELASTICSEARCH_PORT ?= 9200
PROMETHEUS_PORT    ?= 9090
GRAFANA_PORT       ?= 3000
export POSTGRES_PORT KAFKA_PORT CONNECT_PORT ELASTICSEARCH_PORT PROMETHEUS_PORT GRAFANA_PORT

DATABASE_URL      ?= postgres://postgres:postgres@127.0.0.1:$(POSTGRES_PORT)/catalog?sslmode=disable

# CLUSTER=1 stands for three Kafka and three Elasticsearch nodes. Every target needs it then.
# The Compose files are absolute because scripts and tests run elsewhere, and do not come from
# the environment, which may name those of another project.
CLUSTER ?=
ifneq ($(filter-out 1,$(CLUSTER)),)
$(error CLUSTER must be 1 or empty, not "$(CLUSTER)")
endif
ifneq ($(CLUSTER),)
KAFKA_PORT_2         ?= 9093
KAFKA_PORT_3         ?= 9094
ELASTICSEARCH_PORT_2 ?= 9201
ELASTICSEARCH_PORT_3 ?= 9202
export KAFKA_PORT_2 KAFKA_PORT_3 ELASTICSEARCH_PORT_2 ELASTICSEARCH_PORT_3
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT),localhost:$(KAFKA_PORT_2),localhost:$(KAFKA_PORT_3)
ELASTICSEARCH_URL ?= http://127.0.0.1:$(ELASTICSEARCH_PORT),http://127.0.0.1:$(ELASTICSEARCH_PORT_2),http://127.0.0.1:$(ELASTICSEARCH_PORT_3)
COMPOSE_FILE      := $(CURDIR)/deploy/docker-compose.yml:$(CURDIR)/deploy/cluster.yml
else
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT)
ELASTICSEARCH_URL ?= http://127.0.0.1:$(ELASTICSEARCH_PORT)
COMPOSE_FILE      := $(CURDIR)/deploy/docker-compose.yml
endif
export DATABASE_URL KAFKA_BROKERS ELASTICSEARCH_URL COMPOSE_FILE

COMPOSE := docker compose

# On Linux, containers need the host's network to reach the indexers' metrics.
# With Docker Desktop they do not, so say "make monitoring HOST_NETWORK=" in WSL.
HOST_NETWORK ?= $(filter Linux,$(shell uname))
MONITORING_FILES := $(CURDIR)/deploy/monitoring.yml$(if $(HOST_NETWORK),:$(CURDIR)/deploy/monitoring.linux.yml)$(if $(CLUSTER),:$(CURDIR)/deploy/monitoring.cluster.yml)
COMPOSE_ALL := COMPOSE_FILE="$(COMPOSE_FILE):$(MONITORING_FILES)" docker compose
PROMETHEUS_IMAGE = $(shell $(COMPOSE_ALL) config --images prometheus)

# Extra flags for load, index, fanout, reconcile, recover or reindex, e.g. make load ARGS="-rate 500 -duration 1m"
ARGS ?=

.PHONY: up recover down clean monitoring load index fanout reconcile reindex test test-alerts smoke integration faults cluster-faults bench one-node cluster

# A container that was frozen counts as unhealthy until its next check, a minute later in the
# cluster, and Compose gives up on an unhealthy one at once.
up: ## Start the stack and wait until the connector is streaming
	$(if $(CLUSTER),@for i in $$(seq 18); do $(COMPOSE) ps | grep -q '(unhealthy)' || break; sleep 5; done)
	COMPOSE_IGNORE_ORPHANS=true $(COMPOSE) up -d --wait --wait-timeout $(if $(CLUSTER),900,300)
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

one-node:
	$(if $(CLUSTER),$(error "make faults" and "make bench" are for the stack without CLUSTER; use "make cluster-faults"))

cluster:
	$(if $(CLUSTER),,$(error these tests need the cluster: "make up CLUSTER=1", then "make cluster-faults CLUSTER=1"))

faults: one-node monitoring ## Kill and restart each part of the stack under load; stops its containers
	go test -tags faults -count=1 -v -timeout 90m ./test $(ARGS); status=$$?; $(MAKE) up && exit $$status

cluster-faults: cluster monitoring ## Take away one node of each kind in many ways, under load; needs CLUSTER=1
	go test -tags cluster -count=1 -v -timeout 150m ./test $(ARGS); status=$$?; $(MAKE) up && exit $$status

bench: one-node ## Throughput and delay; ARGS="-args -quick" for a short run
	go test -tags bench -count=1 -v -timeout 4h ./test $(ARGS)
