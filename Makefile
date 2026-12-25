# Settings that must last, such as INDEXER_INDEX, one NAME=value per line. Compose reads it too.
-include deploy/.env

POSTGRES_PORT      ?= 5432
KAFKA_PORT         ?= 9092
CONNECT_PORT       ?= 8083
ELASTICSEARCH_PORT ?= 9200
PROMETHEUS_PORT    ?= 9090
GRAFANA_PORT       ?= 3000
export POSTGRES_PORT KAFKA_PORT CONNECT_PORT ELASTICSEARCH_PORT PROMETHEUS_PORT GRAFANA_PORT

# CLUSTER=1 stands for three Kafka and three Elasticsearch nodes. Every target needs it then.
# The Compose files are absolute because scripts and tests run elsewhere, and do not come from
# the environment, which may name those of another project.
CLUSTER ?=
# SECURE=1 stands for encryption, passwords and limited accounts, alone or with CLUSTER=1.
SECURE ?=
# APPS=1 stands for the indexers and fanout in containers that restart by themselves. The secure
# stack has them unless APPS is empty, as the tests need it.
APPS ?= $(SECURE)
ifneq ($(filter-out 1,$(SECURE)),)
$(error SECURE must be 1 or empty, not "$(SECURE)")
endif
ifneq ($(filter-out 1,$(CLUSTER)),)
$(error CLUSTER must be 1 or empty, not "$(CLUSTER)")
endif
SCHEME := $(if $(SECURE),https,http)
ifneq ($(CLUSTER),)
KAFKA_PORT_2         ?= 9093
KAFKA_PORT_3         ?= 9094
ELASTICSEARCH_PORT_2 ?= 9201
ELASTICSEARCH_PORT_3 ?= 9202
export KAFKA_PORT_2 KAFKA_PORT_3 ELASTICSEARCH_PORT_2 ELASTICSEARCH_PORT_3
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT),localhost:$(KAFKA_PORT_2),localhost:$(KAFKA_PORT_3)
ELASTICSEARCH_URL ?= $(SCHEME)://127.0.0.1:$(ELASTICSEARCH_PORT),$(SCHEME)://127.0.0.1:$(ELASTICSEARCH_PORT_2),$(SCHEME)://127.0.0.1:$(ELASTICSEARCH_PORT_3)
COMPOSE_FILE      := $(CURDIR)/deploy/docker-compose.yml:$(CURDIR)/deploy/cluster.yml
else
KAFKA_BROKERS     ?= localhost:$(KAFKA_PORT)
ELASTICSEARCH_URL ?= $(SCHEME)://127.0.0.1:$(ELASTICSEARCH_PORT)
COMPOSE_FILE      := $(CURDIR)/deploy/docker-compose.yml
endif
ifneq ($(SECURE),)
SECRETS           := $(CURDIR)/deploy/secrets
DATABASE_URL      ?= postgres://127.0.0.1:$(POSTGRES_PORT)/catalog?sslmode=verify-full&sslrootcert=$(SECRETS)/ca.crt
COMPOSE_FILE      := $(COMPOSE_FILE):$(CURDIR)/deploy/secure.yml$(if $(CLUSTER),:$(CURDIR)/deploy/secure.cluster.yml)
export SECRETS
# A directory on another machine, for backups of Postgres. Best set in deploy/.env.
ifneq ($(BACKUP_DIR),)
COMPOSE_FILE      := $(COMPOSE_FILE):$(CURDIR)/deploy/backup.yml
export BACKUP_DIR BACKUP_KEEP
endif
else
DATABASE_URL      ?= postgres://postgres:postgres@127.0.0.1:$(POSTGRES_PORT)/catalog?sslmode=disable
endif
VERSION ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
export DATABASE_URL KAFKA_BROKERS ELASTICSEARCH_URL COMPOSE_FILE SECURE APPS VERSION INDEXER_INDEX INDEXER_NEXT_INDEX INDEXERS DLQ_RETENTION_DAYS

COMPOSE := docker compose
# Runs a program once: in a container with its own account, or from the source.
run = $(if $(SECURE)$(APPS),$(COMPOSE) run --rm --build $(1),go run ./cmd/$(1))

# On Linux, containers need the host's network to reach the indexers' metrics.
# With Docker Desktop they do not, so say "make monitoring HOST_NETWORK=" in WSL.
HOST_NETWORK ?= $(filter Linux,$(shell uname))
MONITORING_FILES := $(CURDIR)/deploy/monitoring.yml$(if $(APPS),:$(CURDIR)/deploy/monitoring.apps.yml,$(if $(HOST_NETWORK),:$(CURDIR)/deploy/monitoring.linux.yml))$(if $(CLUSTER),:$(CURDIR)/deploy/monitoring.cluster.yml)$(if $(SECURE),:$(CURDIR)/deploy/monitoring.secure.yml)
COMPOSE_ALL := COMPOSE_FILE="$(COMPOSE_FILE):$(MONITORING_FILES)" docker compose
PROMETHEUS_IMAGE = $(shell $(COMPOSE_ALL) config --images prometheus)

# Extra flags for load, index, fanout, reconcile, recover or reindex, e.g. make load ARGS="-rate 500 -duration 1m"
ARGS ?=

.PHONY: up half-made apps backup restore upgrade-postgres roll needs-backups recover down clean monitoring load index fanout reconcile reindex from-source test test-alerts smoke integration faults containers restore-test upgrade-test cluster-faults bench one-node cluster

# A container that was frozen counts as unhealthy until its next check, a minute later in the
# cluster, and Compose gives up on an unhealthy one at once.
up: half-made ## Start the stack and wait until the connector is streaming
	$(if $(SECURE),./deploy/make-secrets.sh)
	$(if $(CLUSTER),@for i in $$(seq 18); do $(COMPOSE) ps | grep -q '(unhealthy)' || break; sleep 5; done)
	COMPOSE_IGNORE_ORPHANS=true $(COMPOSE) up -d --wait --wait-timeout $(if $(CLUSTER),900,300)
	./deploy/setup-cdc.sh
	$(if $(APPS),$(MAKE) apps)

# Compose gives up on a container that it was replacing when it was killed. Such a one has never run.
half-made:
	@$(COMPOSE_ALL) --profile '*' ps -aq --status created | xargs -r docker rm >/dev/null

apps: half-made ## Start the indexers and fanout in containers, or replace them by the present version
	$(COMPOSE) --profile apps up -d --build --wait --wait-timeout 300 --no-deps indexer fanout $(if $(BACKUP_DIR),backup)
	$(COMPOSE) --profile next $(if $(INDEXER_NEXT_INDEX),up -d --wait --wait-timeout 300 --no-deps indexer-next,rm -sf indexer-next)

needs-backups:
	$(if $(and $(SECURE),$(BACKUP_DIR)),,$(error backups need SECURE=1 and BACKUP_DIR, a directory on another machine))

backup: needs-backups ## Back up Postgres now, besides the daily backup
	$(COMPOSE) run --rm --build backup -once -keep $(or $(BACKUP_KEEP),7)

restore: needs-backups ## Bring everything back from a backup, to TIME="2026-01-31 12:00 UTC" or the latest state
	@TIME="$(TIME)" MAKE="$(MAKE)" ./deploy/restore.sh

upgrade-postgres: ## Move the data of an older big version of Postgres to the present one
	$(if $(APPS),,$(error this needs the programs in containers: APPS=1 or SECURE=1))
	@UPGRADE=1 MAKE="$(MAKE)" ./deploy/restore.sh

roll: half-made ## Replace every container by the present version and certificates, one node at a time
	$(if $(APPS),$(COMPOSE) --profile apps build)
	COMPOSE_FILE="$(COMPOSE_FILE):$(MONITORING_FILES)" COMPOSE_PROFILES='*' ./deploy/roll.sh
	$(MAKE) up

recover: ## Replace a lost replication slot and repair the index; deletes nothing
	./deploy/setup-cdc.sh --recover
	$(call run,reconciler) -repair $(ARGS)

down: ## Stop the stack and its monitoring, keeping data
	$(COMPOSE_ALL) --profile '*' down

clean: ## Stop the stack and its monitoring, and delete their data
	$(COMPOSE_ALL) --profile '*' down --volumes --remove-orphans

monitoring: half-made ## Start Prometheus and Grafana for the running stack
	$(COMPOSE_ALL) up -d --no-deps --wait --wait-timeout 120 kafka-exporter postgres-exporter prometheus grafana
	# Reads changed rules. Docker would never restart it again after "docker kill --signal HUP".
	$(COMPOSE_ALL) exec -T prometheus kill -HUP 1
	@echo "dashboard: http://localhost:$(GRAFANA_PORT)   alerts: http://localhost:$(PROMETHEUS_PORT)/alerts"

load: ## Run the load generator
	$(if $(SECURE),PGUSER=postgres PGPASSFILE=$(SECRETS)/admin/pgpass )go run ./cmd/loadgen $(ARGS)

from-source:
	$(if $(SECURE),$(error with SECURE=1 the indexers and fanout run in containers: "make apps SECURE=1"))

index: from-source ## Run the indexer until interrupted
	go run ./cmd/indexer $(ARGS)

fanout: from-source ## Pass changes of categories and brands on to their products until interrupted
	go run ./cmd/fanout $(ARGS)

reconcile: ## Compare Elasticsearch with Postgres; ARGS="-repair" also repairs
	$(call run,reconciler) $(ARGS)

reindex: ## Build or switch to another index, e.g. ARGS="build -index products_v2"
	$(call run,reindexer) $(ARGS)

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

containers: ## Kill every container under load and change the index; needs APPS=1 or SECURE=1
	$(if $(APPS),,$(error these tests need the programs in containers: "make up APPS=1", then "make containers APPS=1"))
	$(MAKE) monitoring
	go test -tags apps -count=1 -v -timeout 40m ./test $(ARGS)

restore-test: needs-backups ## Restore to earlier moments, also after being killed in every step; needs BACKUP_DIR
	go test -tags restore -count=1 -v -timeout 60m ./test $(ARGS)

# A stack of its own, but on the same ports, so stop the others first.
upgrade-test: export COMPOSE_PROJECT_NAME := elastic-sync-upgrade
upgrade-test: ## Replace older versions under load, or Postgres 17 without CLUSTER=1; needs SECURE=1
	$(if $(SECURE),,$(error this needs SECURE=1))
	$(MAKE) up COMPOSE_FILE="$(COMPOSE_FILE):$(CURDIR)/test/previous$(if $(CLUSTER),.cluster).yml"
	go test -tags upgrade -count=1 -v -timeout 60m ./test $(ARGS)
	$(MAKE) clean

cluster-faults: cluster monitoring ## Take away one node of each kind in many ways, under load; needs CLUSTER=1
	go test -tags cluster -count=1 -v -timeout 150m ./test $(ARGS); status=$$?; $(MAKE) up && exit $$status

bench: one-node ## Throughput and delay; ARGS="-args -quick" for a short run
	go test -tags bench -count=1 -v -timeout 4h ./test $(ARGS)
