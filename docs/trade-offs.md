# Technical Trade-offs

1. **Last-Write-Wins Upsert by SKU vs. Duplicate Rejection:**
   - **Choice:** In-batch deduplication and upsert (`ON CONFLICT (sku) DO UPDATE`) while maintaining an explicit count in `duplicate_sku_rows`.
   - **Trade-off:** Suppliers frequently resend the full catalog or price corrections in the same file; updating the final SKU state guarantees convergence, at the cost of overwriting the earlier occurrence in the same batch (which remains accounted for in the report).
2. **Custom Incremental JSON Parser vs. `ijson`:**
   - **Choice:** Pure-Python incremental scanner using `codecs.getincrementaldecoder` + `json.JSONDecoder.raw_decode`.
   - **Trade-off:** Zero external native C dependency and unified support for JSON arrays, `{"items": [...]}` wrappers, and NDJSON, assuming each individual object fits within the 4 MiB limit.
3. **In-Memory Broker Fallback vs. Mandatory RabbitMQ Dependency:**
   - **Choice:** `MessageBroker` abstraction with `RabbitMQBroker` (`aio-pika` + DLX/DLQ) for production/Docker and `InMemoryAsyncBroker` for container-free development and CI.
   - **Trade-off:** Tests and local validation run in seconds with real redelivery and DLQ simulation, whereas integration tests against a real RabbitMQ broker depend on the Docker Compose environment.
4. **Async SQLite (Tests/Local) vs. PostgreSQL (Production):**
   - **Choice:** SQLAlchemy 2 with explicit dialects for `asyncpg` and `aiosqlite`.
   - **Trade-off:** In SQLite, concurrent writes are serialized by an in-process async lock; in PostgreSQL, multiple workers scale horizontally using native `ON CONFLICT` without an in-memory lock.
