# One command runs the whole pipeline: `make run` (starts Postgres if needed).
.PHONY: up down run run-alatenn run-tallgrass tallgrass-csv test test-unit psql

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
