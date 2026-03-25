# Hugi – Makefile helpers for Docker-based build and test.
# Usage: make [target]

SERVICE := hugi
COMPOSE := docker compose

.PHONY: help build test check run shell clean

help:
	@echo "Hugi – Docker helpers"
	@echo ""
	@echo "  make build   Build the dev image (Ubuntu + Rust nightly)."
	@echo "  make test    Run tests inside the container."
	@echo "  make check   Run cargo check inside the container."
	@echo "  make run     Run the binary inside the container."
	@echo "  make shell   Start a shell in the container (same env as test/run)."
	@echo "  make clean   Remove container and built image."
	@echo ""

up:
	$(COMPOSE) up -d

logs:
	$(COMPOSE) logs -f

build:
	$(COMPOSE) build

test:
	$(COMPOSE) run --rm $(SERVICE) cargo test

check:
	$(COMPOSE) run --rm $(SERVICE) cargo check

run:
	$(COMPOSE) run --rm $(SERVICE) cargo run

shell:
	$(COMPOSE) run --rm $(SERVICE) bash

clean:
	$(COMPOSE) down --rmi local 2>/dev/null || true
	@echo "Image hugi-dev:latest removed (if it existed)."

lint:
	@cargo clippy --all-targets --all-features -- -D warnings
	@cargo fmt --all

local-check:
	cargo check

local-test:
	cargo test

local-run:
	cargo run
