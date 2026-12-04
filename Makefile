VENV := .venv
PYTHON ?= python3.12
SCENARIO ?= flash
SEED ?= 42
DB_URL ?= postgresql://aptos:aptos@127.0.0.1:5433/aptos
TEST_TTL_S := 3
COMPOSE_UP := docker compose up -d --build --wait
PYTEST := DB_URL="$(DB_URL)" "$(VENV)/bin/python" -m pytest

# All paths are relative and quoted: the folder name contains spaces and "&".

.PHONY: up down reset seed check test test-main test-expiry logs psql

up:
	$(COMPOSE_UP)

down:
	docker compose down

reset:
	docker compose down -v
	$(MAKE) up

seed: $(VENV)/.installed
	"$(VENV)/bin/python" "harness/datagen.py" --scenario "$(SCENARIO)" --seed "$(SEED)" --db-url "$(DB_URL)"

check: $(VENV)/.installed
	"$(VENV)/bin/python" "harness/invariant_checker.py" --db-url "$(DB_URL)"

# Two passes: most tests need reservations that stay put; expiry tests need a short TTL.
test: test-main
	$(MAKE) test-expiry

test-main: $(VENV)/.installed
	env -u RESERVATION_TTL_S $(COMPOSE_UP)
	env -u RESERVATION_TTL_S $(PYTEST) -m "not expiry"

# The trap restores the default TTL however this ends: pass, fail or Ctrl-C.
test-expiry: $(VENV)/.installed
	trap 'env -u RESERVATION_TTL_S $(COMPOSE_UP)' EXIT; trap 'exit 130' INT TERM; \
	RESERVATION_TTL_S=$(TEST_TTL_S) $(COMPOSE_UP) && \
	RESERVATION_TTL_S=$(TEST_TTL_S) $(PYTEST) -m expiry

logs:
	docker compose logs -f

psql:
	docker compose exec postgres psql -U aptos -d aptos

$(VENV)/.installed: requirements.txt requirements-dev.txt
	"$(PYTHON)" -m venv "$(VENV)"
	"$(VENV)/bin/python" -m pip install -q -r "requirements-dev.txt"
	touch "$(VENV)/.installed"
