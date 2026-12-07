# ADR 001: Memory-Bounded Streaming, Two-Level Idempotency, and Per-Batch UoW

- **Status:** Accepted
- **Context:** Supplier catalogs arrive with thousands of rows, mixed formats (CSV with embedded JSON variants, JSON arrays, `{"items": [...]}` wrappers, and NDJSON), duplicate SKUs, and corrupted rows. Loading everything into memory or processing in a single transaction causes RAM spikes and total progress loss on partial failures.
- **Decision:**
  1. **Streaming parsers (`parsers.py`):** CSV is read line by line via `csv.DictReader` over `TextIOWrapper`; JSON is scanned incrementally in 64 KiB chunks with `json.JSONDecoder.raw_decode`. Both emit fixed-size batches (`chunk_size`).
  2. **Two-level idempotency:**
     - **File level (`ProcessedFileKey`):** Payload SHA-256 prevents full reprocessing of already completed files.
     - **Batch and SKU level (`IngestionCheckpoint` + `ON CONFLICT (sku) DO UPDATE`):** Broker redeliveries or post-failure resumptions skip already committed batches and perform atomic upserts per canonical SKU.
  3. **Per-batch Unit of Work (`service.py`):** Each batch writes valid products, per-row errors (`IngestionErrorRow`), and the checkpoint (`IngestionCheckpoint`) in the same asynchronous SQLAlchemy 2 transaction.
- **Consequences:**
  - Bounded and predictable memory consumption even on large catalogs.
  - Invalid rows never drop valid items from the same file or block the pipeline.
  - In local SQLite, write serialization via `asyncio.Lock` avoids `database is locked` while keeping tests deterministic, whereas PostgreSQL uses native MVCC and row locks.
