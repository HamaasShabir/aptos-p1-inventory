VENV := .venv
PYTHON ?= python3.12
SCENARIO ?= flash
SEED ?= 42
SHARDS ?= 1
DB_URL ?= postgresql://aptos:aptos@127.0.0.1:5433/aptos
TEST_TTL_S := 3
STRESS_RUNS ?= 10
COMPOSE_UP := docker compose up -d --build --wait
PYTEST := DB_URL="$(DB_URL)" "$(VENV)/bin/python" -m pytest
# Tests need the test-only switches (forced PSP outcomes, CRASH_AT); `make up` leaves them off.
TEST_ENV := env -u RESERVATION_TTL_S -u DB_POOL_SIZE -u CRASH_AT TEST_MODE=1
SHORT_TTL_ENV := $(TEST_ENV) RESERVATION_TTL_S=$(TEST_TTL_S)

# All paths are relative and quoted: the folder name contains spaces and "&".

.PHONY: up down reset seed check alloc-bench hot-sku-bench harness harness-fast test test-main test-expiry stress logs psql

up:
	$(COMPOSE_UP)

down:
	docker compose down

reset:
	docker compose down -v
	$(MAKE) up

seed: $(VENV)/.installed
	"$(VENV)/bin/python" "harness/datagen.py" --scenario "$(SCENARIO)" --seed "$(SEED)" --shards "$(SHARDS)" --db-url "$(DB_URL)"

check: $(VENV)/.installed
	"$(VENV)/bin/python" "harness/invariant_checker.py" --db-url "$(DB_URL)"

# Reads the flash stock from the DB (make seed SCENARIO=flash first); writes harness/out/alloc_bench.md.
alloc-bench: $(VENV)/.installed
	"$(VENV)/bin/python" -m harness.alloc_bench --seed "$(SEED)" --db-url "$(DB_URL)"

# Hot SKU, 1 vs 8 shards, 3 runs each; reseeds the hot-sku scenario before every run and
# leaves 8-shard data behind. Writes harness/out/hot_sku.md. Needs a running stack (make up).
hot-sku-bench: $(VENV)/.installed
	"$(VENV)/bin/python" -m harness.hot_sku_bench --db-url "$(DB_URL)"

# The end-to-end proof run (harness/run_all.sh). Both targets DELETE the database first.
harness: $(VENV)/.installed
	SEED="$(SEED)" bash "harness/run_all.sh"

harness-fast: $(VENV)/.installed
	FAST=1 SEED="$(SEED)" bash "harness/run_all.sh"

# Two passes: most tests need reservations that stay put; expiry tests need a short TTL.
test: test-main
	$(MAKE) test-expiry

test-main: $(VENV)/.installed
	$(TEST_ENV) $(COMPOSE_UP)
	$(PYTEST) -m "not expiry"

# The trap restores the default TTL however this ends: pass, fail or Ctrl-C.
test-expiry: $(VENV)/.installed
	trap '$(TEST_ENV) $(COMPOSE_UP)' EXIT; trap 'exit 130' INT TERM; \
	$(SHORT_TTL_ENV) $(COMPOSE_UP) && \
	RESERVATION_TTL_S=$(TEST_TTL_S) $(PYTEST) -m expiry

# Runs the race, contention and sweeper tests (marker "stress") STRESS_RUNS times in a
# row on each stack, then prints how many runs passed.
stress: $(VENV)/.installed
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

$(VENV)/.installed: requirements.txt requirements-dev.txt
	"$(PYTHON)" -m venv "$(VENV)"
	"$(VENV)/bin/python" -m pip install -q -r "requirements-dev.txt"
	touch "$(VENV)/.installed"
