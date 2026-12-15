.PHONY: up db-up db-down api worker test test-e2e lint

up:        ## full stack: Postgres + API + worker
	docker compose up --build

db-up:     ## just Postgres (local dev & tests)
	docker compose up -d db

db-down:   ## stop everything, drop volumes
	docker compose down -v

api:       ## API with hot reload (expects db-up)
	.venv/bin/uvicorn app.main:app --reload

worker:    ## worker loop (expects db-up)
	.venv/bin/python -m app.worker

test:      ## unit + integration tests (no network)
	.venv/bin/python -m pytest -m "not network"

test-e2e:  ## everything, including a real crawl of quotes.toscrape.com
	.venv/bin/python -m pytest

lint:
	.venv/bin/ruff check .
