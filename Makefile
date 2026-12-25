.PHONY: install test generate dbt-parse dbt-build dbt-docs bundle-validate deploy run backfill

install:
	python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

test:
	python3 -m pytest -q tests

generate:            ## 7 days of local sample files into ./data/landing
	python3 src/data_generator/generate_sms_data.py --output-dir data/landing --start-date 2026-01-01 --days 7

dbt-parse:           ## compile-check the dbt project without a warehouse connection
	cd dbt_project && dbt deps --profiles-dir . && dbt parse --profiles-dir .

dbt-build:           ## needs DATABRICKS_HOST / DATABRICKS_HTTP_PATH / DATABRICKS_TOKEN
	cd dbt_project && dbt deps --profiles-dir . && dbt build --profiles-dir .

dbt-docs:
	cd dbt_project && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .

bundle-validate:
	databricks bundle validate -t dev --var="warehouse_id=$(WAREHOUSE_ID)"

deploy:
	databricks bundle deploy -t dev --var="warehouse_id=$(WAREHOUSE_ID)"

run:
	databricks bundle run sms_daily_pipeline -t dev

backfill:            ## 30 days of history in one go
	databricks bundle run sms_daily_pipeline -t dev --params start_date=2026-01-01,days=30
