# Convenience targets. Every command also works without make (see README).
PY ?= python

.PHONY: install data-initial data-incremental pipeline dashboard test test-snowflake lint docs clean-demo

install:
	pip install -r requirements-dev.txt

data-initial:        ## reference data + Jan-Nov sales
	$(PY) -m retailflow.generate --release initial

data-incremental:    ## December sales + late-arriving November rows
	$(PY) -m retailflow.generate --release incremental

pipeline:            ## ingest -> dbt source freshness -> dbt build -> store results
	$(PY) -m retailflow.pipeline

dashboard:
	streamlit run dashboard/app.py

test:                ## unit + local integration tests (Snowflake tests skip)
	pytest

test-snowflake:      ## live checks, needs credentials in .env
	RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake

lint:
	ruff check . && ruff format --check . && actionlint

docs:                ## dbt docs with lineage graph (demo target)
	cd dbt && DBT_PROFILES_DIR=. dbt docs generate && DBT_PROFILES_DIR=. dbt docs serve

clean-demo:          ## remove generated files and the local DuckDB database
	rm -rf data/landing data/manifest.json data/retailflow.duckdb data/retailflow.duckdb.wal
