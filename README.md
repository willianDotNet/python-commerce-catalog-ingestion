# `python-commerce-catalog-ingestion`

Independent supplier catalog ingestion service (**Fornecedores Atlântico**) built with Python 3.12 to receive heterogeneous CSV and JSON/NDJSON files, validate products, variants, SKUs, prices (`Decimal`), and categories at the edge with versioned contracts, record per-row error reports without discarding valid items, and publish a normalized catalog idempotently.

## Why This Project and Technology Stack

A product pipeline looks simple on the surface, but it exposes fundamentals that separate demo code from senior software engineering: edge validation, explicit contracts, idempotent messages, concurrency control, consistent persistence, and observable error handling. FastAPI and Pydantic demonstrate idiomatic Python fluency; SQLAlchemy and Alembic support safe database evolution; property-based testing and static analysis tools prove a focus on quality. This is the **foundational Python Engineering project** of the portfolio, even without relying on an LLM.

## Implemented Capabilities

- **Memory-bounded streaming parsers (`src/catalog_ingestion/parsers.py`):** line-by-line CSV reading (with embedded JSON variant support) and incremental JSON scanner (arrays, `{"items": [...]} ` wrapper, and NDJSON) in configurable chunks (`chunk_size`).
- **Versioned edge contracts (`src/catalog_ingestion/contracts.py`):** Pydantic v2 (`CatalogItemV1` and `CatalogItemV2` with `brand`, `ean`, `tags`, `active`), idempotent SKU canonicalization (`canonicalize_sku`), exact `Decimal` arithmetic with `ROUND_HALF_UP`, and variant consistency validation.
- **Two-level idempotency + per-batch checkpointing (`src/catalog_ingestion/service.py`):**
  - **File level (`ProcessedFileKey`):** SHA-256 hash prevents reprocessing already completed catalogs (`duplicate_skipped`).
  - **Batch and SKU level (`IngestionCheckpoint` + `ON CONFLICT (sku) DO UPDATE`):** each batch is committed atomically (products, per-row errors, and checkpoint), enabling exact resumption after mid-file failures and absorbing queue redeliveries without duplicating records.
- **Asynchronous messaging (`src/catalog_ingestion/broker.py`):** RabbitMQ (`aio-pika`) support with a *Dead-Letter Exchange* (`catalog.ingestion.dlx` / `catalog.ingestion.dlq`) and an `InMemoryAsyncBroker` fallback with redelivery and DLQ for testing and local development.
- **Observability (`src/catalog_ingestion/telemetry.py`):** OpenTelemetry instrumentation (`Tracer` + `Meter`) recording processed rows, error rows, per-batch latency, and peak memory.
- **Statically and property-verified quality:** `ruff`, `mypy --strict`, `pytest-asyncio`, and property-based tests with `Hypothesis`.

## Additional Documentation

- [Architecture and Mermaid Diagrams](docs/architecture.md)
- [ADR 001 — Memory-Bounded Streaming, Two-Level Idempotency, and Per-Batch UoW](docs/adr/001-idempotent-streaming-and-sqlalchemy-uow.md)
- [Technical Trade-offs](docs/trade-offs.md)
- [MVP → Production Evolution](docs/evolution.md)

## REST Endpoints

| Method | Route | Description |
| --- | --- | --- |
| `GET` | `/health` | Checks API availability and database connection |
| `POST` | `/api/v1/ingest/csv` | Imports a CSV catalog (multipart `file` or raw body) |
| `POST` | `/api/v1/ingest/json` | Imports a JSON v1 catalog (array, `{"items": [...]}` or NDJSON) |
| `POST` | `/api/v2/ingest/json` | Imports a JSON v2 catalog (`brand`, `ean`, `tags`, `active`) |
| `GET` | `/api/jobs/{job_id}` | Queries job status, checkpoints, and per-row errors |
| `GET` | `/api/products` | Lists valid normalized products with pagination and filters |
| `GET` | `/api/benchmark/profile` | Runs an in-process benchmark and returns an OpenTelemetry snapshot |

## Running Locally

### 1. Isolated Python environment (async SQLite + in-memory broker)

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Apply Alembic migrations
alembic upgrade head

# Start the API
uvicorn catalog_ingestion.api:app --reload --port 8000
```

Testing with the sample files in `samples/`:

```bash
curl -F "file=@samples/supplier_catalog.csv" http://localhost:8000/api/v1/ingest/csv
curl -X POST -H "Content-Type: application/json" --data-binary @samples/supplier_catalog.json http://localhost:8000/api/v2/ingest/json
curl "http://localhost:8000/api/products?limit=20&offset=0"
```

### 2. Full stack with Docker Compose (PostgreSQL 16 + RabbitMQ + API)

```bash
cp .env.example .env
docker compose up --build
```

## Quality and Test Verification

```bash
ruff check src tests
mypy src
pytest -v
```

## Profiling Results (5,000 synthetic rows per format)

Actual execution of `python scripts/profile_ingestion.py` (`chunk_size=500`, full transactional persistence in async SQLite with `tracemalloc` enabled):

| Format | Rows | Valid | Errors | Total Time | Throughput | Peak Memory (`tracemalloc`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | 5,000 | 4,950 | 50 | 5.560 s | 899.3 rows/s | 7.94 MiB |
| JSON (`v2.0`) | 5,000 | 4,950 | 50 | 5.143 s | 972.1 rows/s | 7.56 MiB |

## Declared Limitations

- **Local container-free fallback:** By default (`CATALOG_USE_IN_MEMORY_BROKER=true` and `sqlite+aiosqlite`), the API runs with an in-memory async queue and local SQLite (which serializes concurrent writes via `asyncio.Lock`). For true parallelism across multiple workers, use PostgreSQL + RabbitMQ via `docker-compose.yml`.
- **OpenTelemetry export:** `TracerProvider` and `MeterProvider` use in-memory readers/exporters by default (`InMemorySpanExporter` and `InMemoryMetricReader`); integrating with an external OTLP Collector requires adding the corresponding `OTLPSpanExporter`/`OTLPMetricExporter`.
- **Maximum size per individual JSON item:** The incremental scanner supports streams of any length, but assumes each individual JSON object inside the array fits within 4 MiB.
- **Running tests against real PostgreSQL/RabbitMQ:** The automated suite (`pytest`) validates the full pipeline, concurrency, redelivery, DLQ, checkpoints, and Alembic migrations on async SQLite and `InMemoryAsyncBroker`, without depending on external Docker services during unit CI.
