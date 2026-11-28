# ash-domain — developer Makefile
#
# The *core* crate links no `ash-*` code: the shipped extensions and the HLC
# clock are opt-in cargo features (`fsm`, `audit`, `lock`, `hlc`, or
# `extensions` for the three extensions at once), off by default. A consumer who
# does not enable them pulls none of those crates.
#
# All ash-* dependencies come from crates.io, so a fresh checkout builds with
# plain cargo; these targets are shortcuts.

CARGO ?= cargo

.DEFAULT_GOAL := build

.PHONY: help build check test test-all test-minimal run fmt clippy clippy-all doc deny semver bench ci clean

help: ## Show this help.
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

# --- cargo -------------------------------------------------------------------

build: ## Build the workspace.
	$(CARGO) build

check: ## Type-check without producing binaries.
	$(CARGO) check

test: ## Run the test suite (unit, integration, and doc tests).
	$(CARGO) test

test-all: ## Run the test suite with every feature enabled.
	$(CARGO) test --all-features

run: ## Run the sandbox_side_effect example (needs the `sandbox` feature).
	$(CARGO) run --example sandbox_side_effect --features sandbox

fmt: ## Format the code.
	$(CARGO) fmt

clippy: ## Lint with clippy, warnings as errors.
	$(CARGO) clippy --all-targets -- -D warnings

clippy-all: ## Lint every feature with clippy, warnings as errors.
	$(CARGO) clippy --all-targets --all-features -- -D warnings

test-minimal: ## Build and test with every optional feature off (as CI does).
	$(CARGO) build --no-default-features
	$(CARGO) test --no-default-features --lib --tests

doc: ## Build the docs, warnings as errors.
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --workspace --no-deps --all-features

deny: ## Check dependencies: advisories, licenses, bans, sources (needs cargo-deny).
	$(CARGO) deny check

semver: ## Check for breaking changes against crates.io (needs cargo-semver-checks).
	$(CARGO) semver-checks

bench: ## Run the benchmarks.
	$(CARGO) bench --bench pipeline

ci: fmt clippy-all doc test-all test-minimal deny ## Run the local equivalent of CI.

clean: ## Remove cargo build artifacts.
	$(CARGO) clean
