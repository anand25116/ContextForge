# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project rules (non-negotiable)

- **Never list Claude as an author or co-author of a commit.** No `Co-Authored-By: Claude ...` trailers, no Claude attribution lines in commit messages or PR descriptions. (`.claude/settings.json` sets `includeCoAuthoredBy: false`.)
- **The project must stay 100% free and local.** Every component runs in Docker on the developer's machine: no cloud accounts, no paid services, no hosted LLM/embedding APIs, no API keys required to run the stack. Only add tools under OSI-approved open-source licenses that run locally: no source-available licenses (BSL, SSPL, ...) and no enterprise-only features. The stack is Postgres, Debezium, Apache Kafka (KRaft), Kafbat Kafka UI, SeaweedFS, Iceberg (REST catalog), DuckDB, dbt, Dagster, LanceDB, Ollama. Redpanda was rejected for its BSL license and MinIO because its images and repository are no longer published. The Kaggle token for `download-olist` is optional; `generate-sample` must always work as a no-account alternative.
- Datasets are downloaded at runtime and never committed. Everything in `data/` except `data/README.md` is git-ignored.

## Commands

Python 3.11+, managed with `uv`. The Makefile assumes binaries in `.venv/bin` (on Windows, call `.venv/Scripts/...` directly or override `PY`).

```bash
make install        # uv venv .venv && uv pip install -e '.[dev]'
make up             # Postgres 16 (wal_level=logical) via docker compose
make up-lake        # + Kafka, Debezium Connect, Kafka UI, SeaweedFS, Iceberg REST (profile `lake`)
make sample         # synthetic Olist-format CSVs into data/raw/olist (no Kaggle account)
make download       # real Olist dataset from Kaggle (needs KAGGLE_USERNAME/KAGGLE_KEY)
make load           # loader container: init schemas, COPY CSVs, seed shop reference data
make simulate       # simulator container (resumes from checkpoint)
make backfill       # host CLI: contextforge simulate --fast
make status         # row counts + replay clock
make cdc            # register-cdc in the loader container (run BEFORE simulate)
make cdc-status     # connector state + replication slot lag

make lint           # ruff check, ruff format --check, mypy (strict, src/ only)
make fmt            # ruff --fix + ruff format
make test           # unit tests: pytest -m "not integration"
make test-all       # unit + integration
```

Single test: `.venv/bin/pytest tests/unit/test_lifecycle.py::test_name -v`

Integration tests need `CONTEXTFORGE_TEST_DATABASE_URL` (deliberately separate from `DATABASE_URL`); they **DROP and recreate** the `olist_source`, `shop` and `sim` schemas in that database, so point it at a scratch DB such as `.../contextforge_test`. Without it they skip. CI runs lint, tests on Python 3.11–3.13 against Postgres 16, a Docker build, and a full-stack end-to-end job (`up --profile lake → generate-sample → load-olist → register-cdc → simulate --fast`), then `scripts/ci/check_cdc.sh` checks Kafka end offsets against `shop` row counts. No Docker on the dev machine? CI is where the compose stack actually gets exercised.

Ruff: line length 100, rule sets include `S` (bandit) and `N`; `S608` is ignored because SQL is built only from internal constants with identifiers composed via `psycopg.sql`. Keep it that way: never interpolate external values into SQL strings.

## Architecture

The README describes the 7-phase roadmap (CDC → Iceberg lakehouse → dbt → embeddings → MCP server → Dagster → feedback). Phase 1 is done (Postgres, Olist loader, app simulator, CI). Phase 2 is in progress: CDC into Kafka and the lakehouse services (SeaweedFS, Iceberg REST) exist; the Kafka → Iceberg bronze sink and policy-doc ingestion are next. Later-phase services are stubbed as comments at the bottom of `docker-compose.yml`.

### Three Postgres schemas

- `olist_source`: the nine Kaggle CSVs loaded verbatim with `COPY`. Column names mirror the CSV headers exactly, typos included (e.g. `product_name_lenght`). Timestamps are naive São Paulo local time.
- `shop`: the fictional marketplace's operational DB (clean names, FKs, checks, `created_at`/`updated_at` triggers). Debezium captures it: `REPLICA IDENTITY FULL` on every table (deletes/updates carry the full old row) and the `contextforge_cdc` publication over the schema.
- `sim`: the simulator checkpoint (`sim.replay_state`, single row `id = 1`). Not captured by CDC.

DDL lives in `src/contextforge/sql/NNN_*.sql`, applied in filename order by `db.init_db()` and **also** mounted into Postgres' `docker-entrypoint-initdb.d`. Every statement must therefore be idempotent (`IF NOT EXISTS`, `CREATE OR REPLACE`, etc.) and valid both on first boot and on re-run.

### Load vs. simulate split

`load-olist` copies everything into `olist_source` but seeds only **reference data** into `shop` (categories, sellers, products). Customers, orders, items, payments and reviews are never bulk-copied into `shop`; the simulator creates them over time so CDC sees a realistic stream of INSERTs/UPDATEs.

### Simulator pipeline (`src/contextforge/simulator/`)

- `lifecycle.py` is **pure (no I/O)**: turns one `SourceOrder` (final state only) into an ordered list of `Event`s (placed → approved → shipped → delivered → final status → review created → review answered). It forces strictly increasing timestamps (Olist has carrier pick-ups after delivery) and adds a final status event when the dataset's status differs from the last emitted one. Unit-test replay rules here.
- `source.py` reads orders from `olist_source`, converting timestamps with `AT TIME ZONE 'America/Sao_Paulo'` (`config.SOURCE_TIMEZONE`).
- `writer.py` applies one event to `shop`. Every statement must stay **idempotent** (`ON CONFLICT DO NOTHING`, guarded updates), because recovery can re-apply events.
- `replay.py` is the engine: a virtual clock plus a heap of pending events. Real-time mode advances `speed` simulated seconds per wall second; `--fast` steps without sleeping. **Each tick's writes and the checkpoint update commit in one transaction** (exactly-once resume). On start it rebuilds in-flight orders purchased before the checkpoint. It skips multi-hour gaps with no orders; `--rebase-to-now` stores a `time_offset` that shifts all business timestamps. Time sources (`monotonic`, `sleep`, `now`) are injectable for tests.

### CDC (`src/contextforge/cdc/connector.py`)

- `register-cdc` creates/updates the `debezium` login in Python (`ensure_cdc_role`, so the password comes from `CDC_DB_PASSWORD` rather than a committed SQL file), then `PUT`s the connector config to Kafka Connect (idempotent) and waits for RUNNING.
- `connector_config()` is pure and unit-tested. Debezium must use the existing publication and slot (`publication.autocreate.mode=disabled`); bronze depends on `decimal.handling.mode=string`, schemaless JSON, `skipped.operations=none` (TRUNCATE kept) and `snapshot.mode=initial` (reference data arrives as `op=r`).
- Topics are `contextforge.shop.<table>`, one partition each, keyed by primary key.
- `CDC_DATABASE_HOST` is the Postgres host **as Kafka Connect sees it** (`postgres`), not the host CLI's `localhost`.
- Order matters: `load-olist` → `register-cdc` → `simulate`. Replaying before the connector exists loses the update history.
- Kafka is single-node KRaft: containers use `kafka:9092`, the host `localhost:29092`. Kafka UI on 8080, Connect REST on 8083, S3 (SeaweedFS) on 8333, Iceberg REST on 8181.

### Conventions

- `db.connect()` returns an **autocommit** connection; every unit of work opens an explicit `conn.transaction()`. Follow this pattern rather than relying on implicit transactions.
- Configuration comes only from env vars via `config.load_settings()` (`DATABASE_URL`, `CONTEXTFORGE_DATA_DIR`, CDC and S3 settings); see `.env.example`.
- HTTP calls use stdlib `urllib` (no requests dependency); check the URL scheme before `urlopen` and mark it `# noqa: S310`.
- The CLI (`cli.py`, argparse, entry point `contextforge`) is also the Docker image's `ENTRYPOINT`; compose services just pass subcommands. `simulate` maps SIGTERM to `KeyboardInterrupt` so `docker compose stop` shuts down cleanly at a checkpoint.
- `ingest/sample.py` generates synthetic data in the exact Olist CSV format; integration tests and CI depend on it, so keep it in sync with `ingest/olist_files.py` and `002_olist_source.sql` when the source layout changes.
