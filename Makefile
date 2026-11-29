.PHONY: up down db test lint fmt load load-hot

up:          ## Build and start Postgres + the API on :8000
	docker compose up -d --build --wait

down:
	docker compose down

db:          ## Start only Postgres (for running tests locally)
	docker compose up -d --wait db

test: db
	uv run pytest -q

lint:
	uv run ruff check . && uv run ruff format --check .

fmt:
	uv run ruff check --fix . && uv run ruff format .

load:        ## Uniform traffic across 1,000 wallets
	uv run python scripts/loadtest.py --accounts 1000 --concurrency 64 --duration 30

load-hot:    ## Worst case: every transfer fights over the same 2 rows
	uv run python scripts/loadtest.py --accounts 2 --concurrency 64 --duration 30
