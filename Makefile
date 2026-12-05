VENV := .venv
PYTHON ?= python3.12
SCENARIO ?= flash
SEED ?= 42
SHARDS ?= 1
# Host ports of the stack (docker-compose.yml reads the same variables).
APTOS_HTTP_PORT ?= 8080
APTOS_PSP_PORT ?= 9000
APTOS_PG_PORT ?= 5433
export APTOS_HTTP_PORT APTOS_PSP_PORT APTOS_PG_PORT
DB_URL ?= postgresql://aptos:aptos@127.0.0.1:$(APTOS_PG_PORT)/aptos
TEST_TTL_S := 3
STRESS_RUNS ?= 10
COMPOSE_UP := docker compose up -d --build --wait
PYTEST := DB_URL="$(DB_URL)" "$(VENV)/bin/python" -m pytest
# Tests need the test-only switches (forced PSP outcomes, CRASH_AT); `make up` leaves them off.
TEST_ENV := env -u RESERVATION_TTL_S -u DB_POOL_SIZE -u CRASH_AT TEST_MODE=1
SHORT_TTL_ENV := $(TEST_ENV) RESERVATION_TTL_S=$(TEST_TTL_S)

# A one-off container on the compose network: the harness needs no Python on the host.
HARNESS_PY := docker compose --progress quiet --profile harness run --rm -T harness python

# All paths are relative and quoted: the folder name contains spaces and "&".

.PHONY: up down reset seed check alloc-bench hot-sku-bench harness harness-fast harness-image \
	venv require-venv test test-main test-expiry stress logs psql

up:
	$(COMPOSE_UP)

down:
	docker compose down

reset:
	docker compose down -v
	$(MAKE) up

harness-image:
	docker compose --progress quiet --profile harness build harness

# seed, check and the two benchmarks need a running stack (make up).
seed: harness-image
	$(HARNESS_PY) "harness/datagen.py" --scenario "$(SCENARIO)" --seed "$(SEED)" --shards "$(SHARDS)"

check: harness-image
	$(HARNESS_PY) "harness/invariant_checker.py"

# Reads the flash stock from the DB (make seed SCENARIO=flash first); writes harness/out/alloc_bench.md.
alloc-bench: harness-image
	$(HARNESS_PY) "harness/alloc_bench.py" --seed "$(SEED)"

# Hot SKU, 1 vs 8 shards, 3 runs each; reseeds the hot-sku scenario before every run and
# leaves 8-shard data behind. Writes harness/out/hot_sku.md. Needs a running stack (make up).
# The container cannot ask Docker anything, so the ids (for CPU readings) and the replicas'
# pool size are looked up here, on the host.
hot-sku-bench: harness-image
	$(HARNESS_PY) "harness/hot_sku_bench.py" --seed "$(SEED)" \
		--container "app1=$$(docker compose ps -q app1)" \
		--container "app2=$$(docker compose ps -q app2)" \
		--container "postgres=$$(docker compose ps -q postgres)" \
		--replica-pool-size "$$(docker compose exec -T app1 python -c 'from app import config; print(config.DB_POOL_SIZE)')"

# The end-to-end proof run (harness/run_all.sh). Both targets DELETE the database first.
harness:
	SEED="$(SEED)" bash "harness/run_all.sh"

harness-fast:
	FAST=1 SEED="$(SEED)" bash "harness/run_all.sh"

# Only the tests need Python on the host (3.12): they drive docker compose themselves.
venv:
	"$(PYTHON)" -m venv "$(VENV)"
	"$(VENV)/bin/python" -m pip install -q -r "requirements-dev.txt"

require-venv:
	@test -x "$(VENV)/bin/python" && "$(VENV)/bin/python" -c "import pytest" 2>/dev/null || { \
		echo "The tests run on the host and $(VENV) is missing or incomplete."; \
		echo "Run 'make venv' first (needs Python 3.12; or: make venv PYTHON=/path/to/python3.12)."; \
		exit 1; }

# Two passes: most tests need reservations that stay put; expiry tests need a short TTL.
# test and stress start from a fresh stack (down -v): requests or sagas left over from a
# harness run or an earlier session can never leak into the tests.
test: test-main
	$(MAKE) test-expiry

test-main: require-venv
	docker compose down -v
	$(TEST_ENV) $(COMPOSE_UP)
	$(PYTEST) -m "not expiry"

# The trap restores the default TTL however this ends: pass, fail or Ctrl-C.
test-expiry: require-venv
	trap '$(TEST_ENV) $(COMPOSE_UP)' EXIT; trap 'exit 130' INT TERM; \
	$(SHORT_TTL_ENV) $(COMPOSE_UP) && \
	RESERVATION_TTL_S=$(TEST_TTL_S) $(PYTEST) -m expiry

# Runs the race, contention and sweeper tests (marker "stress") STRESS_RUNS times in a
# row on each stack, then prints how many runs passed.
stress: require-venv
	docker compose down -v
	trap '$(TEST_ENV) $(COMPOSE_UP)' EXIT; trap 'exit 130' INT TERM; \
	$(TEST_ENV) $(COMPOSE_UP) || exit 1; \
	main=0; \
	for run in $$(seq $(STRESS_RUNS)); do $(PYTEST) -q -m "stress and not expiry" && main=$$((main + 1)); done; \
	$(SHORT_TTL_ENV) $(COMPOSE_UP) || exit 1; \
	expiry=0; \
	for run in $$(seq $(STRESS_RUNS)); do RESERVATION_TTL_S=$(TEST_TTL_S) $(PYTEST) -q -m "stress and expiry" && expiry=$$((expiry + 1)); done; \
	echo "stress: $$main/$(STRESS_RUNS) main runs passed, $$expiry/$(STRESS_RUNS) expiry runs passed"; \
	test $$main -eq $(STRESS_RUNS) && test $$expiry -eq $(STRESS_RUNS)

logs:
	docker compose logs -f

psql:
	docker compose exec postgres psql -U aptos -d aptos
