# AGENTS.md

This file provides guidance to agents when working with code in this repository.

## Layout (the workspace root is not a code project)

* `Apache Kafka/training/coffee shop/` — markdown labs `01`–`07` plus `docker-compose.yml` (KRaft Kafka `cp-kafka:7.6.0`, Kafdrop on :9000, Flink 1.18 on :8081). Run with `podman compose up -d` / `podman compose down` (run from that folder); no build or tests.
* `confluent/streamhouse/quickstart-streamhouse/` — the only code: a Python/uv + Terraform project (separate git repo with its own `.git`, `AGENTS.md` and `CLAUDE.md`). **Read that `AGENTS.md` first; it is authoritative** (demo story, Lightning/RTCE limits, workshop rules). Everything below applies inside that directory.
* `confluent/cert training/` holds a real Confluent API key file. Never read it into output, copy it or commit it. `credentials.env` and `tmp/` in the project are gitignored secrets.

## Commands (run from `confluent/streamhouse/quickstart-streamhouse/`)

* Setup: `uv sync` (Python >= 3.10; the repo's `.venv` is Python 3.12). Never bare `pip`.
* Lint: `uv run ruff check scripts tests`
* Format check: `uv run ruff format --check scripts tests` (CI runs it; use `uv run ruff format scripts tests` to fix)
* All tests: `uv run pytest`
* Single file / test: `uv run pytest tests/test_workshop.py` or `uv run pytest tests/test_workshop.py::test_name` (or `-k name`); `pit_decisions` tests are in `tests/pit_decisions/`. Pytest `addopts = "-q"`.
* CI runs lint, format and tests on Linux, macOS, Windows and Windows-on-ARM with `PYTHONUTF8=0`, so encoding mistakes fail only there.
* Entry points are `[project.scripts]` in `pyproject.toml` (`uv run deploy`, `destroy`, `airport-datagen`, `airport-app`, `setup-rtce`, `workshop-status`, `f1-*`). `deploy`/`destroy` need Confluent Cloud credentials and create real cloud resources. Do not run them to "test" a change; use `--testing` only when the user asks for a real deploy.

## Code style (ruff, `pyproject.toml`)

* Line length 120, double quotes, space indent, target py310. Rules: E, W, F, I (isort), B, UP, RUF, plus preview rule `PLW1514`. Because of `PLW1514`, every text `open`/`read_text`/`write_text` needs `encoding="utf-8"`. `subprocess` calls that capture text need `encoding="utf-8", errors="replace"`.
* Windows must keep working: start external tools with `processes.exe("name")` and manage local processes through `scripts/processes.py`, never `ps`, `lsof`, `kill` or `os.kill(pid, 0)`. Commands in docs and printed hints need a PowerShell form.
* File names are kebab-case (Python modules snake_case): no spaces, parentheses or uppercase. In markdown, link local files with relative paths.
* Data generators take a seed and a controllable clock. Deploy, reset and teardown paths must be idempotent.
* Prefer readable demo code over generic frameworks. Add to an existing module before adding a new directory.

## Gotchas

* Workshop SQL in `docs/flight-disruptions/workshop.md` must stay identical to `terraform/airline-demo/sql/*`. `tests/test_workshop.py` enforces it, so change both together.
* When you add a workshop step that a later step depends on, add its check in `scripts/workshop_checks.py`.
* Use synthetic data only. Never put secrets in tracked files, docs or sample output.
