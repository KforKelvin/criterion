# One command runs the whole pipeline: `make run` (starts Postgres if needed).
.PHONY: up down run run-alatenn run-tallgrass tallgrass-csv test test-unit psql part2-db part2-load psql-part2

# Tallgrass blocks automated access, so it runs from downloads saved in
# tallgrass_samples/raw. These are the gas days that were saved.
TALLGRASS_DAYS ?= 2026-12-12 2026-12-13 2026-12-14

up:
	docker compose up -d --wait

down:
	docker compose down

# Runs both pipelines; exits non-zero if either has a failed unit.
run: up
	@status=0; \
	$(MAKE) --no-print-directory run-alatenn || status=1; \
	$(MAKE) --no-print-directory run-tallgrass || status=1; \
	exit $$status

# AlaTenn: live, last 3 gas days.
run-alatenn: up
	uv run flow-pipeline --pipeline bbt_alatenn

# Tallgrass: from saved downloads, for the saved gas days.
run-tallgrass: up
	uv run flow-pipeline --pipeline tallgrass_tigt --request-delay 0 $(foreach d,$(TALLGRASS_DAYS),--gas-day $(d))

# Not part of a run: CSV copies of the Tallgrass downloads, for viewing.
tallgrass-csv:
	uv run flow-tallgrass-csv tallgrass_samples/raw tallgrass_samples/csv

# Part 3: push new/changed flow_raw rows to Snowflake, then compare both sides.
# Needs the SNOWFLAKE_* settings in .env.
sync: up
	uv run flow-sync

reconcile: up
	uv run flow-reconcile

test: up
	uv run pytest -v

test-unit:
	uv run pytest -v -m "not db"

psql:
	docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# ---- Part 2: a separate database for the sample data ------------------------
PART2_DB ?= criterion_part2
SAMPLE   ?= sql/part2/sample_flow_records.sql
PSQL_IN  = docker compose exec -T -e PGOPTIONS=--client-min-messages=warning postgres sh -c 'psql -v ON_ERROR_STOP=1 -q -U "$$POSTGRES_USER" -d $(PART2_DB)'

# Creates criterion_part2 with pipeline.flow_raw (no unique index). Safe to re-run.
part2-db: up
	@docker compose exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -tAc "SELECT 1 FROM pg_database WHERE datname = '"'"'$(PART2_DB)'"'"'" | grep -q 1 || createdb -U "$$POSTGRES_USER" $(PART2_DB)'
	@$(PSQL_IN) < sql/schema/001_flow_raw.sql
	@$(PSQL_IN) < sql/part2/00_sample_db.sql
	@echo "$(PART2_DB) ready"

# Empties flow_raw in criterion_part2, then loads the sample file into it.
part2-load: part2-db
	@test -f $(SAMPLE) || { echo "missing $(SAMPLE): save the sample file there, or pass SAMPLE=path"; exit 1; }
	@echo "TRUNCATE pipeline.flow_raw;" | $(PSQL_IN)
	@$(PSQL_IN) < $(SAMPLE)
	@echo "SELECT eff_gas_day, count(*) AS rows FROM pipeline.flow_raw GROUP BY 1 ORDER BY 1;" | $(PSQL_IN)

psql-part2:
	docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d $(PART2_DB)'
