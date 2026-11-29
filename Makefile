PY ?= python
export PG_DSN ?= host=localhost port=5432 user=postgres password=postgres dbname=shop

.PHONY: install lint fmt up down test e2e demo clean

install:   ## Package + dev tools
	$(PY) -m pip install -e ".[dev]"

lint:
	ruff check . && ruff format --check .

fmt:
	ruff check --fix . && ruff format .

up:        ## Postgres 16 with wal_level=logical
	docker compose up -d --wait

down:
	docker compose down -v

test:      ## Unit tests (+ live capture tests when Postgres is up)
	$(PY) -m pytest -q

e2e:       ## Full scenario: snapshot, stream, time travel, crash replay, maintenance
	$(PY) scripts/run_e2e.py

demo:      ## Step by step, the way a scheduler would run it
	$(PY) -m cdc_lake setup-source
	$(PY) -m cdc_lake workload --phase 1
	$(PY) -m cdc_lake capture && $(PY) -m cdc_lake apply && $(PY) -m cdc_lake reconcile
	$(PY) -m cdc_lake workload --phase 2
	$(PY) -m cdc_lake capture && $(PY) -m cdc_lake apply && $(PY) -m cdc_lake reconcile
	$(PY) -m cdc_lake maintain && $(PY) -m cdc_lake analytics

clean:
	rm -rf data .pytest_cache
