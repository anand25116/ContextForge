# ContextForge

**From CDC to MCP: a free, local lakehouse that turns raw data into governed, traceable context for AI agents.**

ContextForge is an open-source, agent-ready data platform that covers the full data engineering
lifecycle: CDC and document ingestion into an Iceberg lakehouse, dbt transformations, PII-safe
embeddings, and an MCP server that serves governed, traceable context to AI agents. It runs 100%
free and local in Docker. No cloud account, no API keys.

> **The goal:** ask an agent *"Why are refunds up in São Paulo this month, and what's our policy?"*
> and get an answer that pulls gold-layer metrics, cites the policy document, and shows the exact
> rows and chunks it used.

![CI](https://github.com/anand25116/contextforge/actions/workflows/ci.yml/badge.svg)

---

## Status

| Phase | Scope | Status |
|---|---|---|
| 1. Foundation | Docker, Postgres + Olist load, app simulator, CI | ✅ |
| 2. Ingestion | Debezium CDC → Kafka → Iceberg bronze; incremental doc ingestion | 🚧 CDC into Kafka done; bronze sink and doc ingestion next |
| 3. Transformation | dbt silver/gold, tests, data contracts, semantic metrics layer | ⏳ |
| 4. AI data layer | Parsing, PII redaction, chunking, embeddings (LanceDB), delete propagation | ⏳ |
| 5. Serving | MCP server + agent with access control | ⏳ |
| 6. Orchestration & observability | Dagster assets, freshness SLAs, lineage, alerts | ⏳ |
| 7. Feedback & polish | Trace capture, eval metrics, dashboard, demo | ⏳ |

---

## Architecture

```mermaid
flowchart LR
    subgraph gen["Generation"]
        SIM["App simulator<br/>(replays Olist history)"]
        DOCS["Policy docs<br/>(PDF / Markdown)"]
        SUP["Support tickets<br/>(Bitext dataset)"]
    end

    subgraph oltp["Operational DB"]
        PG[("Postgres<br/>shop schema")]
    end

    subgraph ingest["Ingestion"]
        DBZ["Debezium<br/>(CDC)"]
        RP[["Kafka<br/>(KRaft)"]]
        WATCH["Doc watcher"]
    end

    subgraph lake["Lakehouse (SeaweedFS + Iceberg)"]
        BR["Bronze<br/>raw change events"]
        SV["Silver<br/>cleaned, conformed"]
        GD["Gold<br/>metrics & marts"]
    end

    subgraph ai["AI data layer"]
        CH["Parse → redact PII<br/>→ chunk → embed"]
        VEC[("LanceDB")]
    end

    subgraph serve["Serving"]
        MCP["MCP server<br/>search_docs · query_metrics · lookup_customer"]
        AGENT["Agent"]
    end

    SIM --> PG --> DBZ --> RP --> BR
    DOCS --> WATCH --> BR
    SUP --> PG
    BR -- dbt --> SV -- dbt --> GD
    BR --> CH --> VEC
    GD --> MCP
    VEC --> MCP
    MCP <--> AGENT
    AGENT -. traces & feedback .-> BR

    classDef done fill:#d4edda,stroke:#28a745;
    class SIM,PG,DBZ,RP done;
```

Undercurrents across every stage: **Dagster** orchestration, **data contracts and dbt tests**,
**lineage** from answer back to source row, **PII governance**, and **observability** (freshness
SLAs, quality scores on every agent answer).

### Stack (all open source, all local)

| Layer | Tool |
|---|---|
| Operational DB | PostgreSQL 16 (logical replication on) |
| CDC & streaming | Debezium (Kafka Connect), Apache Kafka (KRaft), Kafbat Kafka UI |
| Object storage & table format | SeaweedFS (S3 API), Apache Iceberg (REST catalog) |
| Query & transform | DuckDB (Trino optional), dbt |
| Orchestration | Dagster |
| Vectors & AI | LanceDB, Ollama (`nomic-embed-text` + a small Llama/Qwen model) |
| Serving | Model Context Protocol (MCP) server |

Storage and compute are kept engine-agnostic (Iceberg + dbt), so a cloud warehouse such as
Snowflake can be added later as another target without rewriting the pipeline.

---

## Data flow

1. **Generate.** The simulator replays real Olist orders into Postgres as live inserts and updates.
   New policy docs land in a folder.
2. **Ingest.** Debezium streams row changes into Kafka; a watcher detects new, changed and
   deleted documents.
3. **Store.** Everything lands raw in Iceberg tables on SeaweedFS (bronze).
4. **Transform.** dbt models silver and gold (revenue, late deliveries, refund rate). Documents are
   parsed, PII-redacted, chunked and embedded into LanceDB.
5. **Serve.** An MCP server exposes three tools to an agent: search docs, query metrics, and look up
   a customer or order (with permissions).
6. **Feed back.** Every agent question and answer is logged back to the lakehouse, scored for
   quality, and shown on a dashboard.

### Data sources (all free)

| Source | What | Used for |
|---|---|---|
| [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) | ~100K real orders, 2016–2018: customers, sellers, products, items, payments, reviews | Structured data and CDC |
| [Bitext customer support](https://huggingface.co/datasets/bitext/Bitext-customer-support-llm-chatbot-training-dataset) | ~27K support conversations | Unstructured text (Phase 4) |
| Self-written policy docs | ~20 returns / shipping / refund policies | RAG with citations (Phase 4) |

Datasets are downloaded at runtime and **never committed**. Olist is licensed CC BY-NC-SA 4.0.

---

## Phase 1: what's here

### Database layout

| Schema | Purpose |
|---|---|
| `olist_source` | The nine Olist CSVs loaded as-is (column names and quirks preserved). Read-only history. |
| `shop` | The marketplace's operational database: clean names, FKs, checks, `created_at` / `updated_at`. The simulator writes here; Debezium captures every change to it. |
| `sim` | The simulator's checkpoint. Not captured. |

`shop` is CDC-ready from day one: `wal_level=logical`, `REPLICA IDENTITY FULL` on every table (so
updates carry full before-images), and a `contextforge_cdc` publication over the schema.

```mermaid
erDiagram
    customers ||--o{ orders : places
    orders ||--|{ order_items : contains
    orders ||--o{ order_payments : "paid by"
    orders ||--o{ order_reviews : "reviewed in"
    products ||--o{ order_items : "sold as"
    sellers ||--o{ order_items : fulfils
    product_categories ||--o{ products : groups
```

### The app simulator

Olist only stores the *final* state of each order. A CDC pipeline needs a *history* of changes,
so the simulator rebuilds what the app would have written, step by step:

| Step | Change in `shop` |
|---|---|
| Order placed | `INSERT` customer (first order), order (`created`), items, payments |
| Payment approved | `UPDATE orders SET status='approved', approved_at=…` |
| Handed to carrier | `UPDATE … status='shipped', delivered_carrier_at=…` |
| Delivered | `UPDATE … status='delivered', delivered_customer_at=…` |
| Canceled / unavailable / invoiced | `UPDATE … status=<final>` |
| Review left | `INSERT order_reviews` |
| Review answered | `UPDATE order_reviews SET answered_at=…` |

How it behaves:

- **Virtual clock.** Real-time mode advances `--speed` simulated seconds per real second (default
  3600: one hour of marketplace traffic per second). `--fast` backfills with no sleeping.
- **Exactly-once checkpoints.** Each tick's writes and the checkpoint commit in one transaction.
  Kill it at any point (`Ctrl+C`, `docker compose stop`) and the next run resumes from the
  checkpoint. An integration test crashes the replay three times and checks the result is
  identical to an uninterrupted run.
- **Data repair.** Some Olist rows record carrier pick-up *after* customer delivery. The simulator
  forces each order's events into a valid order, since a real app could never emit them otherwise.
- **`--rebase-to-now`** shifts all business timestamps so the replay looks like it's happening
  today (useful for freshness SLAs in Phase 6).
- **Gap skipping.** Olist has months with no orders in 2016; the clock jumps over them.

## Phase 2: ingestion (in progress)

Every committed change to `shop` streams through Debezium into Kafka, one topic per table
(`contextforge.shop.orders`, ...), keyed by primary key so changes to a row stay in order.

| Piece | Details |
|---|---|
| Debezium connector `shop-cdc` | Reads the existing `contextforge_cdc` publication through `pgoutput` and never creates or alters it. Registered by `contextforge register-cdc`, which also creates a dedicated `debezium` login (replication + read-only on `shop`). |
| Snapshot | Sellers, products and categories are loaded before CDC starts, so the initial snapshot emits them as `op = r`. |
| Message format | Plain JSON without a schema registry. Prices arrive as decimal strings. `TRUNCATE` (from `simulate --reset`) is kept in the stream. |
| WAL safety | `max_slot_wal_keep_size=2GB` stops a forgotten replication slot from filling the disk. `contextforge cdc-status` shows how far behind the slot is. |
| Lakehouse services | SeaweedFS (S3 API, bucket `lakehouse`) and an Iceberg REST catalog are running; the bronze sink that fills them is next. |

Local UIs: Kafka UI at <http://localhost:8080>, Kafka Connect REST at <http://localhost:8083>,
Iceberg REST at <http://localhost:8181/v1/config>.

---

## Quick start

Prerequisites: Docker, Python 3.11+, and [uv](https://docs.astral.sh/uv/) (or plain `pip`).

```bash
git clone https://github.com/anand25116/contextforge.git && cd contextforge
cp .env.example .env
make install          # .venv with the CLI and dev tools
make up-lake          # Postgres, Kafka, Debezium, Kafka UI, SeaweedFS, Iceberg catalog
                      # (or `make up` for Postgres alone)
```

**Get the data**, one of:

```bash
# A) Kaggle API: create a token at https://www.kaggle.com/settings, then
export KAGGLE_USERNAME=... KAGGLE_KEY=...      # or save ~/.kaggle/kaggle.json
make download

# B) Browser: download the zip from the Kaggle dataset page, then
.venv/bin/contextforge download-olist --zip ~/Downloads/archive.zip

# C) No account: a small synthetic dataset in the exact Olist format
make sample
```

**Load and run:**

```bash
make load             # COPY CSVs into olist_source, seed sellers/products into shop
make cdc              # register the Debezium connector (before simulating!)
make simulate         # start the simulator container (1 simulated hour per second)
make status           # row counts + replay clock
make cdc-status       # connector state + replication slot lag
```

Register CDC before the first replay: changes made while no connector is attached reach
Kafka only as their final state (via the snapshot), not as a history of updates.

Or drive it from the host CLI:

```bash
.venv/bin/contextforge simulate --speed 86400                # 1 simulated day per second
.venv/bin/contextforge simulate --fast --until 2017-06-01    # backfill to a date, then stop
.venv/bin/contextforge simulate --reset --rebase-to-now      # start over, dated "today"
```

Peek at the live data:

```bash
docker exec -it contextforge-postgres psql -U contextforge -c \
  "SELECT status, count(*) FROM shop.orders GROUP BY 1 ORDER BY 2 DESC;"
```

---

## Development

```bash
make lint             # ruff + mypy (strict)
make test             # unit tests
CONTEXTFORGE_TEST_DATABASE_URL=postgresql://contextforge:contextforge@localhost:5432/contextforge_test \
  make test-all       # + integration tests (they DROP schemas in that database)
```

CI (GitHub Actions) runs lint, unit and integration tests against Postgres 16 on Python
3.11–3.13, builds the Docker image, and runs the full stack end to end (generate → load →
register CDC → replay), checking that every `shop` change reached Kafka.

```
contextforge/
├── src/contextforge/
│   ├── cli.py              # `contextforge` command
│   ├── db.py               # connections, idempotent schema bootstrap
│   ├── sql/                # DDL (also mounted into Postgres' initdb)
│   ├── ingest/             # Kaggle download, CSV validation, COPY loader, sample generator
│   ├── cdc/                # Debezium connector config, Kafka Connect client, CDC role
│   └── simulator/          # lifecycle rules (pure), source reader, writer, replay engine
├── tests/{unit,integration}/
├── docker-compose.yml
├── Dockerfile
└── .github/workflows/ci.yml
```

## License

Code: [MIT](LICENSE). Data: each dataset keeps its own license (Olist: CC BY-NC-SA 4.0).
