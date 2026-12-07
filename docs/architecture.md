# Architecture — `python-commerce-catalog-ingestion`

Independent catalog ingestion service for **Fornecedores Atlântico**, designed to receive heterogeneous files (CSV and JSON/NDJSON), validate contracts at the edge with Pydantic v2, process in memory-bounded batches, and publish an idempotent normalized catalog.

## Ingestion Flow Overview

```mermaid
flowchart LR
    Supplier["Fornecedores Atlântico<br/>(CSV / JSON v1 & v2)"] --> API["FastAPI REST API<br/>(/api/v1/ingest/*, /api/v2/ingest/*)"]
    API --> Hash["SHA-256 Idempotency Key"]
    Hash -->|Already processed| Skip["Returns Report<br/>(duplicate_skipped)"]
    Hash -->|New or Incomplete| Stream["Streaming Parsers<br/>(Line-by-line CSV / Incremental JSON)"]
    Stream -->|Bounded batches| Broker["Message Broker<br/>(RabbitMQ aio-pika / InMemory)"]
    Broker -->|Redelivery + DLQ| Worker["CatalogIngestionService<br/>(Pydantic v2 + UoW Batch)"]
    Worker -->|Valid Records| Upsert["PostgreSQL / SQLite<br/>(ON CONFLICT sku DO UPDATE)"]
    Worker -->|Invalid Records| Errors["ingestion_error_rows"]
    Worker -->|Atomic Commit| Checkpoint["ingestion_checkpoints"]
    Worker --> OTel["OpenTelemetry<br/>(Tracer + Meter)"]
    Upsert --> Query["GET /api/products & /api/jobs/{id}"]
```

## Per-Batch Transaction and Checkpoint Lifecycle

```mermaid
sequenceDiagram
    participant P as Streaming Parser
    participant B as Broker (RabbitMQ / Queue)
    participant S as CatalogIngestionService
    participant DB as SQLAlchemy Async DB

    P->>B: Publishes CatalogBatchMessage(job_id, batch_index, rows)
    B->>S: Delivers batch (attempt=1)
    S->>S: Validates rows with CatalogItemV1 / CatalogItemV2
    S->>DB: BEGIN TRANSACTION
    S->>DB: Checks IngestionCheckpoint(job_id, batch_index)
    alt Batch already committed (redelivery)
        DB-->>S: Existing checkpoint -> idempotent skip
    else New batch
        S->>DB: INSERT ... ON CONFLICT (sku) DO UPDATE
        S->>DB: INSERT IngestionErrorRow (invalid rows)
        S->>DB: INSERT IngestionCheckpoint(batch_index)
        S->>DB: UPDATE IngestionJob counters
        DB-->>S: COMMIT
    end
    S->>B: ACK (or NACK/Requeue -> DLQ after max_retries)
```
