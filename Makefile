# One command runs the whole pipeline: `make run` (starts Postgres if needed).
.PHONY: up down run test test-unit psql

up:
	docker compose up -d --wait

down:
	docker compose down

run: up
	uv run flow-pipeline

test: up
	uv run pytest -v

test-unit:
	uv run pytest -v -m "not db"

psql:
	docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'
