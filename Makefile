COMPOSE ?= docker compose
GO ?= go
E2E_KAFKA_PORT ?= 39092
E2E_RUN ?= .

.PHONY: test test-e2e up down logs

test:
	$(GO) test ./...

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=50 consumer

test-e2e:
	@set -eu; \
	project="soa-dz-6-e2e-$$(date +%s)-$$$$"; \
	export KAFKA_HOST_PORT="$(E2E_KAFKA_PORT)"; \
	export KAFKA_HEAP_OPTS="$${KAFKA_HEAP_OPTS:--Xms256m -Xmx512m}"; \
	export MAX_HEAP_SIZE="$${MAX_HEAP_SIZE:-512M}"; \
	set -- -p "$$project" -f docker-compose.yml; \
	trap 'status=$$?; \
		if [ "$$status" -ne 0 ]; then $(COMPOSE) "$$@" logs --tail=40 || :; fi; \
		$(COMPOSE) "$$@" down --volumes --rmi local || status=1; \
		exit "$$status"' EXIT; \
	trap 'exit 130' INT; \
	trap 'exit 143' TERM; \
	$(COMPOSE) "$$@" up -d --build --wait --wait-timeout 180; \
	E2E_COMPOSE_PROJECT="$$project" \
	E2E_KAFKA_ADDR="$$( $(COMPOSE) "$$@" port kafka 9092 )" \
	E2E_CASSANDRA_ADDR="$$( $(COMPOSE) "$$@" port cassandra 9042 )" \
	$(GO) test -tags=e2e -v -count=1 -timeout=3m -run '$(E2E_RUN)' ./tests/e2e
