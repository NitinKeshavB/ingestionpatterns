# Local dev — credential-free lint + unit tests; bundle validate/deploy need dev auth.
# Deployments above dev: client CI only (Service Principal).
#
# Git Bash (Windows) or bash + GNU Make 4.3+. Uses .ONESHELL + "+" recipes (not tabs).
#   make setup && make ci

SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.ONESHELL:
.RECIPEPREFIX := +

ifeq ($(OS),Windows_NT)
ifndef MSYSTEM
$(error Run this Makefile from Git Bash on Windows — you are in PowerShell/CMD, where make falls back to cmd.exe and the bash recipes fail. Open "Git Bash" in the bundle directory and re-run, e.g. make setup. See docs/local-workbench-windows.md)
endif
endif

# DBX_CLI_MIN_VERSION: floor from dbx-domain-template (databricks_template_schema.json).
DBX_CLI_MIN_VERSION ?= 0.236.0
# Standalone platform-governance bundle; it defines no jobs (dashboard only).
DOMAIN ?= platform_governance
JOB    ?= $(DOMAIN)_job
# Local bundle commands use your personal target; shared `dev` is deployed by CI.
TARGET ?= sandbox

VENV ?= .venv
ifneq ($(wildcard $(VENV)/Scripts),)
  VENV_BIN := $(VENV)/Scripts
else
  VENV_BIN := $(VENV)/bin
endif

.PHONY: help setup check-tools hooks py-setup lint test ai-tools validate deploy-dev run ci pre-commit clean

help: ## Show targets
+ @echo "Credential-free: setup check-tools hooks py-setup lint test ci pre-commit"
+ @echo "AI agent tooling: ai-tools (requires a CLI with the aitools command)"
+ @echo "Needs dev auth:  validate deploy-dev run"
+ @echo "Windows: Git Bash + GNU Make 4.3+. See docs/local-workbench-windows.md"

setup: check-tools py-setup hooks ## Bootstrap local tooling
+ @echo "Setup complete. Run: make ci"
+ @echo "When authed to dev: make validate / make deploy-dev / make run"

check-tools: ## Verify uv + Databricks CLI (>= $(DBX_CLI_MIN_VERSION)) on PATH
+ command -v uv >/dev/null || { echo "uv not found (https://docs.astral.sh/uv/)"; exit 1; }
+ command -v databricks >/dev/null || { echo "databricks CLI not found (https://docs.databricks.com/dev-tools/cli/)"; exit 1; }
+ have=$$(databricks --version 2>/dev/null | sed -nE 's/.* v([0-9]+\.[0-9]+\.[0-9]+).*/\1/p' | head -1)
+ test -n "$$have" || { echo "could not parse databricks CLI version"; exit 1; }
+ if [ "$$(printf '%s\n%s\n' "$(DBX_CLI_MIN_VERSION)" "$$have" | sort -V | head -1)" != "$(DBX_CLI_MIN_VERSION)" ]; then
+   echo "Databricks CLI v$$have is older than required minimum v$(DBX_CLI_MIN_VERSION)"; exit 1
+ fi

hooks: ## Install pre-commit hooks (via the uv-managed venv)
+ bundle_root="$$(pwd)"
+ repo_root="$$(git rev-parse --show-toplevel)"
+ cd "$$repo_root"
+ uv run --project "$$bundle_root" pre-commit install --install-hooks
+ test -f "$$(git rev-parse --git-path hooks/pre-commit)" || { echo "pre-commit hook missing after install"; exit 1; }

py-setup: ## Provision the pinned Python + uv venv from pyproject.toml (+ uv.lock)
+ command -v uv >/dev/null || { echo "uv not found (https://docs.astral.sh/uv/)"; exit 1; }
+ uv python install
+ uv sync
+ echo "py-setup OK ($$(uv run python --version))"

lint: ## Run linters (same as CI)
+ uv run ruff check .
+ uv run sqlfluff lint --dialect databricks . || true

test: ## Unit tests
+ if [[ -d tests/unit ]] && compgen -G "tests/unit/test_*.py" >/dev/null; then
+   uv run pytest tests/unit -q
+ else
+   echo "No unit tests yet; skipping"
+ fi

ai-tools: ## Install the Databricks bundle skill in the repository
+ repo_root="$$(git rev-parse --show-toplevel)"
+ databricks aitools install --path "$$repo_root/.github/skills" --skills databricks-dabs

validate: ## Bundle validate -t $(TARGET) (requires `databricks auth login`)
+ databricks bundle validate -t $(TARGET)

deploy-dev: validate ## Deploy to your personal sandbox target
+ databricks bundle deploy -t $(TARGET)

run: ## Run $(JOB) in your sandbox deployment
+ databricks bundle run $(JOB) -t $(TARGET)

ci: lint test ## Credential-free gate (lint + unit tests)
+ echo "ci OK"

pre-commit: ## Run pre-commit on all files
+ bundle_root="$$(pwd)"
+ repo_root="$$(git rev-parse --show-toplevel)"
+ cd "$$repo_root"
+ uv run --project "$$bundle_root" pre-commit run --all-files

clean: ## Remove the local uv venv
+ $(RM) -r $(VENV)
