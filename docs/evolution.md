# Project Evolution (MVP → Production Architecture)

## Phase 1 — MVP (Implemented)
- Ingestion of **Fornecedores Atlântico** catalogs in CSV and JSON.
- Validation of SKU, price (`Decimal`), currency, stock, category, and variants with Pydantic v2.
- Per-row error report generation (`IngestionErrorRow`) without discarding valid items.
- REST exposure of valid normalized products (`GET /api/products`).

## Phase 2 — Reliability and Asynchronous Scale (Implemented)
- Streaming parsers with configurable `chunk_size` and bounded memory.
- Versioned contracts (`CatalogItemV1` and `CatalogItemV2` with `brand`, `ean`, `tags`, `active`).
- Asynchronous queue with `aio-pika` (RabbitMQ + DLX/DLQ) and `InMemoryAsyncBroker` fallback with redelivery.
- Idempotency via file SHA-256 hash, per-batch checkpointing, and concurrency-safe SKU upserts.
- OpenTelemetry observability (`Tracer` + `Meter`) and profiling endpoint (`GET /api/benchmark/profile`).

## Recommended Next Steps
- Dedicated worker separated from the HTTP API consuming directly from the `catalog.ingestion.batches` queue.
- OTLP gRPC/HTTP exporter pointing to a Collector (Grafana Tempo / Prometheus) via environment variables.
- Raw file storage in Object Storage (S3/GCS) with presigned URL processing for catalogs > 100 MB.
