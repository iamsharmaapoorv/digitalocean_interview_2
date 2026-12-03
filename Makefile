.DEFAULT_GOAL := help
COMPOSE := docker compose
DEV_RUN := $(COMPOSE) --progress quiet --profile test run --rm --build test

.PHONY: help test lint fmt lock up down logs

help: ## List the available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

test: ## Run the full test suite against a real Postgres
	$(DEV_RUN) pytest $(ARGS)

lint: ## Run ruff and mypy
	$(DEV_RUN) sh -c "ruff check . && ruff format --check . && mypy"

fmt: ## Format the code and apply safe lint fixes
	$(COMPOSE) --progress quiet --profile test run --rm --build -v "$(CURDIR)":/app test \
		sh -c "ruff format . && ruff check --fix ."

lock: ## Re-resolve dependencies into uv.lock
	docker run --rm -v "$(CURDIR)":/app -w /app -e UV_PROJECT_ENVIRONMENT=/tmp/venv \
		ghcr.io/astral-sh/uv:0.13.12-python3.12-trixie-slim uv lock

up: ## Start the stack in the background
	$(COMPOSE) up --build -d

down: ## Stop the stack and delete its data
	$(COMPOSE) --profile test down --volumes --remove-orphans

logs: ## Follow the logs of every service
	$(COMPOSE) logs -f
