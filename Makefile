VENV := .venv
PYTHON ?= python3.12
SCENARIO ?= flash
SEED ?= 42
DB_URL ?= postgresql://aptos:aptos@127.0.0.1:5433/aptos

# All paths are relative and quoted: the folder name contains spaces and "&".

.PHONY: up down reset seed test logs psql

up:
	docker compose up -d --build --wait

down:
	docker compose down

reset:
	docker compose down -v
	$(MAKE) up

seed: $(VENV)/.installed
	"$(VENV)/bin/python" "harness/datagen.py" --scenario "$(SCENARIO)" --seed "$(SEED)" --db-url "$(DB_URL)"

test: up $(VENV)/.installed
	DB_URL="$(DB_URL)" "$(VENV)/bin/python" -m pytest

logs:
	docker compose logs -f

psql:
	docker compose exec postgres psql -U aptos -d aptos

$(VENV)/.installed: requirements.txt requirements-dev.txt
	"$(PYTHON)" -m venv "$(VENV)"
	"$(VENV)/bin/python" -m pip install -q -r "requirements-dev.txt"
	touch "$(VENV)/.installed"
