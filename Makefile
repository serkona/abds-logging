.PHONY: run stop schema gen load setup teardown streamer-start streamer-stop test
export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)
COMPOSE = docker compose --env-file .env.local
PYTHON = $(COMPOSE) exec -T app python
CH = $(COMPOSE) exec -T clickhouse-1 clickhouse-client

run: volume/POSTGRES_PASSWORD.env volume/SUPERSET_SECRET_KEY.env
	mkdir -p data/logs volume/airflow/logs volume/airflow/offsets volume/superset
	$(COMPOSE) up -d --wait --wait-timeout 420 --build

volume/%.env:
	mkdir -p volume
	@umask 077; value=$$(openssl rand -hex 32) && printf '%s=%s\n' '$*' "$$value" > "$@"

stop:
	$(COMPOSE) --profile stream down

schema:
	$(CH) --multiquery < sql/schema.sql
	$(CH) --multiquery < sql/backfill.sql
	$(COMPOSE) start app
	$(PYTHON) -m scripts.kafka create

gen:
	$(PYTHON) -m scripts.generate

load:
	$(PYTHON) -m scripts.load

setup: schema gen load

teardown:
	$(COMPOSE) stop streamer app
	$(COMPOSE) run --rm --no-deps app python -m scripts.kafka drop
	$(CH) --query "DROP DATABASE IF EXISTS logging ON CLUSTER logging SYNC"
	$(COMPOSE) exec -T airflow python -c "from pathlib import Path; [p.unlink() for p in Path('/data/offsets').glob('*.json')]"

streamer-start:
	$(COMPOSE) up -d --no-deps streamer

streamer-stop:
	$(COMPOSE) stop streamer
	$(PYTHON) -m scripts.kafka wait

test:
	$(PYTHON) -m coverage run --source=app,scripts -m unittest discover -s tests -v
	$(PYTHON) -m coverage report -m
