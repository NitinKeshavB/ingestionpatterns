# Local workbench setup (Windows)

Guide for Windows contributors to a generated bundle. Use the bundle's **Makefile** from **Git Bash** for local checks.

**Bundle validate / deploy** to a live dev workspace need `databricks auth login`.
Deployments to test / uat / prod are **client CI only** (Service Principal).

## What you can do locally

| Command | Purpose |
|---------|---------|
| `make setup` | One-time bootstrap (tool check, uv venv, git hooks) |
| `make ci` | Credential-free gate: lint + unit tests |
| `make ai-tools` | Install the Databricks bundle skill in the repository's `.github/skills/` (requires a CLI with `aitools install --path`) |
| `make validate` | `databricks bundle validate -t dev` (needs dev auth) |
| `make deploy-dev` | Deploy bundle to dev workspace (needs dev auth) |
| `make run` | Run the sample domain job in dev |
| `make pre-commit` | Run the full pre-commit stack manually |
| `make help` | List all targets |

## Prerequisites

### 1. Shell — use Git Bash

The Makefile requires **GNU Make** and **bash**. Install [Git for Windows](https://git-scm.com/download/win)
and open **Git Bash** in the bundle directory. Requires **GNU Make 4.3+**.

### 2. One-shot bootstrap (elevated PowerShell)

Corporate Windows machines with Chocolatey pre-provisioned:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\bootstrap.ps1
```

This installs `git`, `make`, and `uv`, then runs `make setup` in Git Bash.

### 3. Databricks CLI

Install the Databricks CLI separately (corporate packaging varies), then:

```bash
databricks auth login
```

Minimum version: **v0.236.0** (enforced by `make check-tools`).

## Day-to-day workflow

```bash
make ci                  # before push (offline)
make validate            # when authed to dev
make deploy-dev
make run
```

Or rely on hooks after `make setup`:

```bash
git add .
git commit -m "your message"
```

## Troubleshooting

### Run from Git Bash

```bash
which make bash
make help
```

If you ran `make` from PowerShell/CMD, open **Git Bash** and retry.

### `'make' is not recognized`

```powershell
choco install make
```

Restart the terminal, or re-run `scripts\bootstrap.ps1`.

### `uv not found`

```powershell
choco install uv
```

Or: https://docs.astral.sh/uv/

### `pre-commit` / hook errors after setup

```bash
make hooks
test -f "$(git rev-parse --git-path hooks/pre-commit)" && echo 'hook installed'
```

## Related Docs

- [Bundle guide](../BUNDLE.md) — quick-start commands and bundle overview
- The template repository's `docs/locked-contract.md` describes bundle settings enforced by CI; that maintainer document is not copied into generated projects.
