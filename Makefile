.PHONY: run test dbt airflow clean

run:
	python -m spark.jobs.batch_pipeline

test:
	pytest -q

dbt:
	cd dbt && dbt build --profiles-dir .

airflow:
	docker compose up

clean:
	rm -rf data/lake/* state/* reports/* logs/* dbt/target data/analytics.duckdb
