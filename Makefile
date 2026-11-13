SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help start stop restart

help:
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

start: ## Start local Airflow (UI http://localhost:8080, admin/admin)
	astro dev start --no-browser

stop: ## Stop local Airflow (containers stop, metadata DB is kept)
	astro dev stop

restart: ## Restart local Airflow, e.g. after changing requirements.txt or .env
	astro dev restart
