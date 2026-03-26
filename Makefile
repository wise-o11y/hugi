# Hugi – Makefile helpers
# Usage: make help | make <target>

SERVICE := hugi
COMPOSE := docker compose

# All phony targets (keep in sync with `help`).
.PHONY: help \
	env run stop restart logs \
	build test check shell clean docker-clean \
	fmt lint \
	local-check local-test local-run \
	loadtest

# Default goal: same as `make help` (first real target with a recipe).
help:
	@echo "Hugi – Makefile targets"
	@echo ""
	@echo "Docker (docker compose; needs .env — run \`make env\` once):"
	@echo "  make env          Create .env from .env.template if missing"
	@echo "  make run          Start stack in background (\`compose up -d\`)"
	@echo "  make stop         Stop stack (\`compose down\`)"
	@echo "  make restart      Recreate containers (\`up -d --force-recreate\`) to pick up .env changes"
	@echo "  make logs         Follow container logs (\`-f\`)"
	@echo "  make build        Build the dev image"
	@echo "  make test         cargo test inside the container"
	@echo "  make check        cargo check inside the container"
	@echo "  make shell        Interactive bash in the container"
	@echo "  make clean        Remove ./data and recreate an empty directory"
	@echo "  make docker-clean compose down and remove local image (best-effort)"
	@echo ""
	@echo "Local (host toolchain, no Docker):"
	@echo "  make fmt          cargo fmt --all (rewrite files)"
	@echo "  make lint         clippy -D warnings + rustfmt --check (no writes)"
	@echo "  make local-check  cargo check"
	@echo "  make local-test   cargo test"
	@echo "  make local-run    cargo run (pass args: make local-run ARGS='-- --help')"
	@echo "  make loadtest     k6 load test (script: LOADTEST_SCRIPT=, options: K6_ARGS=)"
	@echo ""

# Docker targets depend on env so compose can read env_file: .env
env:
	@test -f .env || cp .env.template .env
	@echo "env: .env ready (from .env.template if it was missing)"

run: env
	$(COMPOSE) up -d

stop: env
	$(COMPOSE) down

restart: env
	$(COMPOSE) up -d --force-recreate

logs: env
	$(COMPOSE) logs -f

build: env
	$(COMPOSE) build

test: env
	$(COMPOSE) run --rm $(SERVICE) cargo test

check: env
	$(COMPOSE) run --rm $(SERVICE) cargo check

shell: env
	$(COMPOSE) run --rm $(SERVICE) bash

clean:
	rm -rf data
	mkdir -p data
	@echo "clean: ./data removed and recreated"

docker-clean: env
	$(COMPOSE) down --rmi local 2>/dev/null || true
	@echo "docker-clean: compose down --rmi local (errors ignored if nothing was up)"

fmt:
	cargo fmt --all

lint:
	cargo clippy --all-targets --all-features -- -D warnings
	cargo fmt --all --check

local-check:
	cargo check

local-test:
	cargo test

local-run:
	cargo run $(ARGS)

LOADTEST_SCRIPT ?= hack/simple.k6.js

loadtest:
	k6 run $(K6_ARGS) $(LOADTEST_SCRIPT)
