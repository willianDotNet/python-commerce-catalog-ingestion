from __future__ import annotations

import asyncio
import time
import tracemalloc
import uuid
from collections.abc import Iterator
from contextlib import nullcontext
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, BinaryIO, Literal

from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_ingestion.broker import InMemoryAsyncBroker, MessageBroker
from catalog_ingestion.contracts import (
    BenchmarkProfileResponse,
    CatalogBatchMessage,
    CatalogItemV1,
    CatalogItemV2,
    IngestionReport,
    JobStatusResponse,
    NormalizedCatalogRecord,
    NormalizedProductResponse,
    ProductListResponse,
    RowError,
)
from catalog_ingestion.database import DatabaseManager
from catalog_ingestion.models import (
    IngestionCheckpoint,
    IngestionErrorRow,
    IngestionJob,
    NormalizedProduct,
    ProcessedFileKey,
)
from catalog_ingestion.parsers import compute_sha256, stream_csv_batches, stream_json_batches
from catalog_ingestion.telemetry import CatalogTelemetry


class SimulatedCrashError(RuntimeError):
    """Raised when a test simulates a mid-batch worker failure."""


class CatalogIngestionService:
    """Idempotent streaming catalog ingestion engine with batch checkpoints."""

    def __init__(
        self,
        db: DatabaseManager,
        *,
        broker: MessageBroker | None = None,
        telemetry: CatalogTelemetry | None = None,
        chunk_size: int = 250,
        max_retries: int = 3,
    ) -> None:
        self.db = db
        self.broker: MessageBroker = broker or InMemoryAsyncBroker()
        self.telemetry: CatalogTelemetry = telemetry or CatalogTelemetry()
        self.chunk_size = chunk_size
        self.max_retries = max_retries
        # SQLite permits only one concurrent writer; Postgres uses MVCC row locks natively.
        self._sqlite_write_lock: asyncio.Lock | None = asyncio.Lock() if db.is_sqlite else None

    def _write_guard(self) -> Any:
        if self._sqlite_write_lock is not None:
            return self._sqlite_write_lock
        return nullcontext()

    async def ingest_csv(
        self,
        source: bytes | BinaryIO,
        *,
        schema_version: Literal["1.0", "2.0"] = "1.0",
        async_via_broker: bool = False,
        resume_job_id: str | None = None,
        crash_after_batch: int | None = None,
        chunk_size: int | None = None,
    ) -> IngestionReport:
        """Ingest a CSV supplier catalog."""
        return await self._ingest(
            source=source,
            source_format="csv",
            schema_version=schema_version,
            async_via_broker=async_via_broker,
            resume_job_id=resume_job_id,
            crash_after_batch=crash_after_batch,
            chunk_size=chunk_size or self.chunk_size,
        )

    async def ingest_json(
        self,
        source: bytes | BinaryIO,
        *,
        schema_version: Literal["1.0", "2.0"] = "1.0",
        async_via_broker: bool = False,
        resume_job_id: str | None = None,
        crash_after_batch: int | None = None,
        chunk_size: int | None = None,
    ) -> IngestionReport:
        """Ingest a JSON (array, envelope, or NDJSON) supplier catalog."""
        return await self._ingest(
            source=source,
            source_format="json",
            schema_version=schema_version,
            async_via_broker=async_via_broker,
            resume_job_id=resume_job_id,
            crash_after_batch=crash_after_batch,
            chunk_size=chunk_size or self.chunk_size,
        )

    async def _ingest(
        self,
        *,
        source: bytes | BinaryIO,
        source_format: Literal["csv", "json"],
        schema_version: Literal["1.0", "2.0"],
        async_via_broker: bool,
        resume_job_id: str | None,
        crash_after_batch: int | None,
        chunk_size: int,
    ) -> IngestionReport:
        idempotency_key = compute_sha256(source)

        with self.telemetry.tracer.start_as_current_span(
            "catalog.ingest",
            attributes={
                "source_format": source_format,
                "schema_version": schema_version,
                "idempotency_key": idempotency_key,
            },
        ):
            job_id, already_completed = await self._initialize_or_resume_job(
                idempotency_key=idempotency_key,
                source_format=source_format,
                schema_version=schema_version,
                resume_job_id=resume_job_id,
            )
            if already_completed is not None:
                return already_completed

            batch_iter: Iterator[tuple[int, int, list[tuple[int, dict[str, Any]]]]]
            if source_format == "csv":
                batch_iter = stream_csv_batches(source, chunk_size=chunk_size)
            else:
                batch_iter = stream_json_batches(source, chunk_size=chunk_size)

            try:
                if async_via_broker:
                    enqueued = 0
                    for batch_index, start_row, rows in batch_iter:
                        msg = CatalogBatchMessage(
                            message_id=f"{job_id}:{batch_index}",
                            job_id=job_id,
                            idempotency_key=idempotency_key,
                            source_format=source_format,
                            schema_version=schema_version,
                            batch_index=batch_index,
                            start_row=start_row,
                            rows=rows,
                        )
                        await self.broker.publish_batch(msg)
                        enqueued += 1

                    if crash_after_batch is not None:
                        await self._consume_with_simulated_crash(crash_after_batch)
                    else:
                        await self.broker.consume_batches(
                            self.process_batch_message,
                            max_messages=enqueued + self.max_retries * 4,
                            max_retries=self.max_retries,
                        )
                else:
                    for batch_index, start_row, rows in batch_iter:
                        msg = CatalogBatchMessage(
                            message_id=f"{job_id}:{batch_index}",
                            job_id=job_id,
                            idempotency_key=idempotency_key,
                            source_format=source_format,
                            schema_version=schema_version,
                            batch_index=batch_index,
                            start_row=start_row,
                            rows=rows,
                        )
                        await self.process_batch_message(msg)
                        if crash_after_batch is not None and batch_index >= crash_after_batch:
                            raise SimulatedCrashError(
                                f"Simulated crash after committing batch {batch_index}"
                            )
            except Exception:
                await self._mark_job_failed(job_id)
                raise

            return await self._finalize_job(
                job_id=job_id,
                idempotency_key=idempotency_key,
                source_format=source_format,
                schema_version=schema_version,
            )

    async def _consume_with_simulated_crash(self, crash_after_batch: int) -> None:
        async def _guarded_handler(msg: CatalogBatchMessage) -> None:
            await self.process_batch_message(msg)
            if msg.batch_index >= crash_after_batch:
                raise SimulatedCrashError(
                    f"Simulated crash after committing batch {msg.batch_index}"
                )

        await self.broker.consume_batches(
            _guarded_handler,
            max_retries=1,
        )
        raise SimulatedCrashError(f"Simulated crash after batch {crash_after_batch}")

    async def _initialize_or_resume_job(
        self,
        *,
        idempotency_key: str,
        source_format: Literal["csv", "json"],
        schema_version: Literal["1.0", "2.0"],
        resume_job_id: str | None,
    ) -> tuple[str, IngestionReport | None]:
        async with self._write_guard(), self.db.session() as session, session.begin():
            existing_key = await session.get(ProcessedFileKey, idempotency_key)
            if existing_key is not None:
                prev_job = await session.get(IngestionJob, existing_key.job_id)
                if prev_job is not None:
                    err_rows = (
                        await session.execute(
                            select(IngestionErrorRow)
                            .where(IngestionErrorRow.job_id == prev_job.job_id)
                            .order_by(IngestionErrorRow.row_number.asc())
                        )
                    ).scalars().all()
                    return prev_job.job_id, IngestionReport(
                        job_id=prev_job.job_id,
                        idempotency_key=idempotency_key,
                        source_format=source_format,
                        schema_version=schema_version,
                        status="duplicate_skipped",
                        total_rows=prev_job.total_rows,
                        valid_rows=prev_job.valid_rows,
                        inserted_or_updated_rows=prev_job.inserted_or_updated_rows,
                        duplicate_sku_rows=prev_job.duplicate_sku_rows,
                        error_rows=prev_job.error_rows,
                        last_checkpoint_batch=prev_job.last_checkpoint_batch,
                        deduplicated_by_file=True,
                        errors=[
                            RowError(
                                row_number=e.row_number,
                                raw_sku=e.raw_sku,
                                error_code=e.error_code,
                                message=e.message,
                                raw_payload=e.raw_payload_json,
                            )
                            for e in err_rows
                        ],
                    )

            if resume_job_id is not None:
                resumed_job = await session.get(IngestionJob, resume_job_id)
                if resumed_job is not None:
                    resumed_job.status = "in_progress"
                    return resumed_job.job_id, None

            # Resume unfinished job matching the same file idempotency key automatically
            unfinished = (
                await session.execute(
                    select(IngestionJob)
                    .where(
                        IngestionJob.idempotency_key == idempotency_key,
                        IngestionJob.status.in_(["in_progress", "failed"]),
                    )
                    .order_by(IngestionJob.created_at.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if unfinished is not None:
                unfinished.status = "in_progress"
                return unfinished.job_id, None

            job_id = f"job-{uuid.uuid4().hex[:12]}"
            session.add(
                IngestionJob(
                    job_id=job_id,
                    idempotency_key=idempotency_key,
                    source_format=source_format,
                    schema_version=schema_version,
                    status="in_progress",
                )
            )
            return job_id, None

    async def process_batch_message(self, message: CatalogBatchMessage) -> None:
        """Process one batch transactionally with checkpoint and SKU idempotency."""
        started = time.perf_counter()
        tracing_started = False
        if not tracemalloc.is_tracing():
            tracemalloc.start()
            tracing_started = True

        with self.telemetry.tracer.start_as_current_span(
            "catalog.process_batch",
            attributes={
                "job_id": message.job_id,
                "batch_index": message.batch_index,
                "row_count": len(message.rows),
                "attempt": message.attempt,
            },
        ):
            valid_records, row_errors, in_batch_dupes = self._validate_batch_rows(
                message.rows,
                default_schema_version=message.schema_version,
            )

            async with self._write_guard(), self.db.session() as session, session.begin():
                # Idempotent checkpoint guard: skip if batch already committed
                existing_cp = (
                    await session.execute(
                        select(IngestionCheckpoint).where(
                            IngestionCheckpoint.job_id == message.job_id,
                            IngestionCheckpoint.batch_index == message.batch_index,
                        )
                    )
                ).scalar_one_or_none()
                if existing_cp is not None:
                    return

                job = await session.get(IngestionJob, message.job_id)
                if job is None:
                    job = IngestionJob(
                        job_id=message.job_id,
                        idempotency_key=message.idempotency_key,
                        source_format=message.source_format,
                        schema_version=message.schema_version,
                        status="in_progress",
                    )
                    session.add(job)
                    await session.flush()

                cross_batch_dupes = 0
                if valid_records:
                    skus = list(valid_records.keys())
                    existing_same_job_skus = set(
                        (
                            await session.execute(
                                select(NormalizedProduct.sku).where(
                                    NormalizedProduct.sku.in_(skus),
                                    NormalizedProduct.last_job_id == message.job_id,
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    cross_batch_dupes = len(existing_same_job_skus)
                    await self._upsert_products(
                        session=session,
                        records=list(valid_records.values()),
                        job_id=message.job_id,
                    )

                for err in row_errors:
                    session.add(
                        IngestionErrorRow(
                            job_id=message.job_id,
                            row_number=err.row_number,
                            raw_sku=err.raw_sku,
                            error_code=err.error_code,
                            message=err.message,
                            raw_payload_json=err.raw_payload,
                        )
                    )

                last_row_number = (
                    message.rows[-1][0] if message.rows else message.start_row
                )
                session.add(
                    IngestionCheckpoint(
                        job_id=message.job_id,
                        batch_index=message.batch_index,
                        last_row_number=last_row_number,
                        rows_processed=len(message.rows),
                    )
                )

                job.total_rows += len(message.rows)
                job.valid_rows += len(valid_records) + in_batch_dupes
                job.inserted_or_updated_rows += len(valid_records)
                job.duplicate_sku_rows += in_batch_dupes + cross_batch_dupes
                job.error_rows += len(row_errors)
                job.last_checkpoint_batch = max(job.last_checkpoint_batch, message.batch_index)

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        _, peak_bytes = tracemalloc.get_traced_memory()
        if tracing_started:
            tracemalloc.stop()

        self.telemetry.record_batch(
            source_format=message.source_format,
            schema_version=message.schema_version,
            processed_rows=len(valid_records),
            error_rows=len(row_errors),
            latency_ms=elapsed_ms,
            memory_peak_bytes=peak_bytes,
        )

    def _validate_batch_rows(
        self,
        rows: list[tuple[int, dict[str, Any]]],
        *,
        default_schema_version: Literal["1.0", "2.0"],
    ) -> tuple[dict[str, NormalizedCatalogRecord], list[RowError], int]:
        valid_by_sku: dict[str, NormalizedCatalogRecord] = {}
        errors: list[RowError] = []
        in_batch_dupes = 0

        for row_number, raw_row in rows:
            raw_sku_val = raw_row.get("sku")
            raw_sku = str(raw_sku_val) if raw_sku_val is not None else None

            if "__invalid_row_type" in raw_row or "__extra_columns" in raw_row:
                errors.append(
                    RowError(
                        row_number=row_number,
                        raw_sku=raw_sku,
                        error_code="STRUCTURAL_ERROR",
                        message="Row structure does not match expected catalog schema",
                        raw_payload=raw_row,
                    )
                )
                continue

            payload = dict(raw_row)
            row_version = str(payload.get("schema_version") or default_schema_version)

            try:
                if row_version == "2.0":
                    record = CatalogItemV2.model_validate(payload).to_normalized()
                elif row_version == "1.0":
                    record = CatalogItemV1.model_validate(payload).to_normalized()
                else:
                    raise ValueError(f"Unsupported schema_version: {row_version}")
            except (ValidationError, ValueError) as exc:
                errors.append(
                    RowError(
                        row_number=row_number,
                        raw_sku=raw_sku,
                        error_code="VALIDATION_ERROR",
                        message=str(exc).splitlines()[0][:500],
                        raw_payload=raw_row,
                    )
                )
                continue

            if record.sku in valid_by_sku:
                in_batch_dupes += 1
            valid_by_sku[record.sku] = record

        return valid_by_sku, errors, in_batch_dupes

    async def _upsert_products(
        self,
        *,
        session: AsyncSession,
        records: list[NormalizedCatalogRecord],
        job_id: str,
    ) -> None:
        if not records:
            return

        now = datetime.now(UTC)
        values = [
            {
                "sku": rec.sku,
                "name": rec.name,
                "description": rec.description,
                "category": rec.category,
                "brand": rec.brand,
                "ean": rec.ean,
                "price": rec.price,
                "currency": rec.currency,
                "stock_qty": rec.stock_qty,
                "supplier_code": rec.supplier_code,
                "variants_json": rec.variants,
                "tags_json": rec.tags,
                "schema_version": rec.schema_version,
                "active": rec.active,
                "last_job_id": job_id,
                "created_at": now,
                "updated_at": now,
            }
            for rec in records
        ]

        dialect = session.bind.dialect.name if session.bind is not None else "sqlite"
        if dialect == "postgresql":
            pg_stmt = pg_insert(NormalizedProduct).values(values)
            pg_upsert = pg_stmt.on_conflict_do_update(
                index_elements=["sku"],
                set_={
                    "name": pg_stmt.excluded.name,
                    "description": pg_stmt.excluded.description,
                    "category": pg_stmt.excluded.category,
                    "brand": pg_stmt.excluded.brand,
                    "ean": pg_stmt.excluded.ean,
                    "price": pg_stmt.excluded.price,
                    "currency": pg_stmt.excluded.currency,
                    "stock_qty": pg_stmt.excluded.stock_qty,
                    "supplier_code": pg_stmt.excluded.supplier_code,
                    "variants_json": pg_stmt.excluded.variants_json,
                    "tags_json": pg_stmt.excluded.tags_json,
                    "schema_version": pg_stmt.excluded.schema_version,
                    "active": pg_stmt.excluded.active,
                    "last_job_id": pg_stmt.excluded.last_job_id,
                    "updated_at": pg_stmt.excluded.updated_at,
                },
            )
            await session.execute(pg_upsert)
        else:
            sq_stmt = sqlite_insert(NormalizedProduct).values(values)
            sq_upsert = sq_stmt.on_conflict_do_update(
                index_elements=["sku"],
                set_={
                    "name": sq_stmt.excluded.name,
                    "description": sq_stmt.excluded.description,
                    "category": sq_stmt.excluded.category,
                    "brand": sq_stmt.excluded.brand,
                    "ean": sq_stmt.excluded.ean,
                    "price": sq_stmt.excluded.price,
                    "currency": sq_stmt.excluded.currency,
                    "stock_qty": sq_stmt.excluded.stock_qty,
                    "supplier_code": sq_stmt.excluded.supplier_code,
                    "variants_json": sq_stmt.excluded.variants_json,
                    "tags_json": sq_stmt.excluded.tags_json,
                    "schema_version": sq_stmt.excluded.schema_version,
                    "active": sq_stmt.excluded.active,
                    "last_job_id": sq_stmt.excluded.last_job_id,
                    "updated_at": sq_stmt.excluded.updated_at,
                },
            )
            await session.execute(sq_upsert)

    async def _mark_job_failed(self, job_id: str) -> None:
        async with self._write_guard(), self.db.session() as session, session.begin():
            job = await session.get(IngestionJob, job_id)
            if job is not None:
                job.status = "failed"

    async def _finalize_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        source_format: Literal["csv", "json"],
        schema_version: Literal["1.0", "2.0"],
    ) -> IngestionReport:
        async with self._write_guard(), self.db.session() as session, session.begin():
            job = await session.get(IngestionJob, job_id)
            if job is None:
                raise RuntimeError(f"Job {job_id} missing during finalization")

            final_status: Literal["completed", "partial", "failed"]
            if job.valid_rows == 0 and job.error_rows > 0:
                final_status = "failed"
            elif job.error_rows > 0:
                final_status = "partial"
            else:
                final_status = "completed"
            job.status = final_status

            dialect = session.bind.dialect.name if session.bind is not None else "sqlite"
            key_row = {
                "idempotency_key": idempotency_key,
                "job_id": job.job_id,
                "source_format": source_format,
                "created_at": datetime.now(UTC),
            }
            if dialect == "postgresql":
                await session.execute(
                    pg_insert(ProcessedFileKey).values(key_row).on_conflict_do_nothing()
                )
            else:
                await session.execute(
                    sqlite_insert(ProcessedFileKey).values(key_row).on_conflict_do_nothing()
                )

            err_rows = (
                await session.execute(
                    select(IngestionErrorRow)
                    .where(IngestionErrorRow.job_id == job_id)
                    .order_by(IngestionErrorRow.row_number.asc())
                )
            ).scalars().all()

            return IngestionReport(
                job_id=job.job_id,
                idempotency_key=idempotency_key,
                source_format=source_format,
                schema_version=schema_version,
                status=final_status,
                total_rows=job.total_rows,
                valid_rows=job.valid_rows,
                inserted_or_updated_rows=job.inserted_or_updated_rows,
                duplicate_sku_rows=job.duplicate_sku_rows,
                error_rows=job.error_rows,
                last_checkpoint_batch=job.last_checkpoint_batch,
                deduplicated_by_file=False,
                errors=[
                    RowError(
                        row_number=e.row_number,
                        raw_sku=e.raw_sku,
                        error_code=e.error_code,
                        message=e.message,
                        raw_payload=e.raw_payload_json,
                    )
                    for e in err_rows
                ],
            )

    async def get_job_status(self, job_id: str) -> JobStatusResponse | None:
        """Fetch job status, checkpoints count, and recorded row errors."""
        async with self.db.session() as session:
            job = await session.get(IngestionJob, job_id)
            if job is None:
                return None

            checkpoints_count = (
                await session.execute(
                    select(func.count(IngestionCheckpoint.id)).where(
                        IngestionCheckpoint.job_id == job_id
                    )
                )
            ).scalar_one()

            err_rows = (
                await session.execute(
                    select(IngestionErrorRow)
                    .where(IngestionErrorRow.job_id == job_id)
                    .order_by(IngestionErrorRow.row_number.asc())
                )
            ).scalars().all()

            return JobStatusResponse(
                job_id=job.job_id,
                idempotency_key=job.idempotency_key,
                source_format=job.source_format,
                schema_version=job.schema_version,
                status=job.status,
                total_rows=job.total_rows,
                valid_rows=job.valid_rows,
                inserted_or_updated_rows=job.inserted_or_updated_rows,
                duplicate_sku_rows=job.duplicate_sku_rows,
                error_rows=job.error_rows,
                last_checkpoint_batch=job.last_checkpoint_batch,
                checkpoints_committed=int(checkpoints_count),
                errors=[
                    RowError(
                        row_number=e.row_number,
                        raw_sku=e.raw_sku,
                        error_code=e.error_code,
                        message=e.message,
                        raw_payload=e.raw_payload_json,
                    )
                    for e in err_rows
                ],
                created_at=job.created_at,
                updated_at=job.updated_at,
            )

    async def list_products(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        category: str | None = None,
        sku: str | None = None,
        supplier_code: str | None = None,
        active: bool | None = None,
    ) -> ProductListResponse:
        """Query published normalized products with filtering and pagination."""
        async with self.db.session() as session:
            filters: list[Any] = []
            if category is not None:
                filters.append(NormalizedProduct.category == category)
            if sku is not None:
                filters.append(NormalizedProduct.sku == sku.strip().upper())
            if supplier_code is not None:
                filters.append(NormalizedProduct.supplier_code == supplier_code.strip().upper())
            if active is not None:
                filters.append(NormalizedProduct.active == active)

            count_stmt = select(func.count(NormalizedProduct.id)).where(*filters)
            total = int((await session.execute(count_stmt)).scalar_one())

            query = (
                select(NormalizedProduct)
                .where(*filters)
                .order_by(NormalizedProduct.sku.asc())
                .limit(limit)
                .offset(offset)
            )
            rows = (await session.execute(query)).scalars().all()

            items = [
                NormalizedProductResponse(
                    id=row.id,
                    sku=row.sku,
                    name=row.name,
                    description=row.description,
                    category=row.category,
                    brand=row.brand,
                    ean=row.ean,
                    price=Decimal(row.price),
                    currency=row.currency,
                    stock_qty=row.stock_qty,
                    supplier_code=row.supplier_code,
                    variants=row.variants_json,
                    tags=row.tags_json,
                    schema_version=row.schema_version,
                    active=row.active,
                    updated_at=row.updated_at,
                )
                for row in rows
            ]
            return ProductListResponse(items=items, total=total, limit=limit, offset=offset)

    async def run_benchmark_profile(
        self, *, synthetic_rows: int = 1000
    ) -> BenchmarkProfileResponse:
        """Benchmark streaming validation and peak memory on synthetic rows."""
        tracemalloc.start()
        started = time.perf_counter()

        def _synthetic_csv_bytes(count: int) -> bytes:
            lines = ["sku,name,category,price,currency,stock_qty,supplier_code"]
            for idx in range(1, count + 1):
                lines.append(
                    f"ATL-BENCH-{idx:05d},Produto Benchmark {idx},Eletrônicos,"
                    f"{(19.90 + (idx % 100)):.2f},BRL,{idx % 250},ATLANTICO"
                )
            return "\n".join(lines).encode("utf-8")

        payload = _synthetic_csv_bytes(synthetic_rows)
        processed = 0
        errors = 0
        for _batch_idx, _start_row, batch_rows in stream_csv_batches(
            payload, chunk_size=self.chunk_size
        ):
            valid_map, batch_errs, _ = self._validate_batch_rows(
                batch_rows, default_schema_version="1.0"
            )
            processed += len(valid_map)
            errors += len(batch_errs)

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        self.telemetry.record_batch(
            source_format="csv",
            schema_version="1.0",
            processed_rows=processed,
            error_rows=errors,
            latency_ms=elapsed_ms,
            memory_peak_bytes=peak_bytes,
        )
        snap = self.telemetry.snapshot()
        duration_sec = max(elapsed_ms / 1000.0, 1e-6)

        return BenchmarkProfileResponse(
            synthetic_rows=synthetic_rows,
            chunk_size=self.chunk_size,
            duration_ms=round(elapsed_ms, 3),
            throughput_rows_per_sec=round(synthetic_rows / duration_sec, 2),
            peak_traced_memory_mb=round(peak_bytes / (1024 * 1024), 4),
            telemetry_processed_rows=snap.processed_rows,
            telemetry_error_rows=snap.error_rows,
            telemetry_avg_batch_latency_ms=snap.avg_batch_latency_ms,
        )
