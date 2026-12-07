from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select

from catalog_ingestion.api import create_app
from catalog_ingestion.broker import InMemoryAsyncBroker
from catalog_ingestion.config import Settings
from catalog_ingestion.contracts import CatalogBatchMessage
from catalog_ingestion.database import DatabaseManager
from catalog_ingestion.models import IngestionCheckpoint, NormalizedProduct
from catalog_ingestion.service import CatalogIngestionService, SimulatedCrashError

SAMPLES_DIR = Path(__file__).resolve().parents[1] / "samples"
ROOT_DIR = Path(__file__).resolve().parents[1]


@pytest.fixture
async def db_manager(tmp_path: Path) -> AsyncIterator[DatabaseManager]:
    db_file = tmp_path / "test_catalog.db"
    manager = DatabaseManager(f"sqlite+aiosqlite:///{db_file}")
    await manager.init_db()
    try:
        yield manager
    finally:
        await manager.dispose()


async def test_csv_ingestion_error_report_and_dedup_within_file(
    db_manager: DatabaseManager,
) -> None:
    service = CatalogIngestionService(db=db_manager, chunk_size=3)
    csv_bytes = (SAMPLES_DIR / "supplier_catalog.csv").read_bytes()

    report = await service.ingest_csv(csv_bytes)

    assert report.source_format == "csv"
    assert report.status == "partial"
    assert report.total_rows == 8
    assert report.error_rows == 3
    assert report.valid_rows == 5
    assert report.duplicate_sku_rows == 1  # ATL-TECLADO-02 appears twice
    assert [e.row_number for e in report.errors] == [4, 5, 7]

    products = await service.list_products(limit=50, offset=0)
    assert products.total == 4
    skus = {p.sku: p for p in products.items}
    assert "ATL-CAFE-001" in skus
    assert len(skus["ATL-CAFE-001"].variants) == 2
    assert skus["ATL-TECLADO-02"].price == Decimal("339.90")
    assert skus["ATL-TECLADO-02"].stock_qty == 95


async def test_json_v2_and_ndjson_ingestion(db_manager: DatabaseManager) -> None:
    service = CatalogIngestionService(db=db_manager, chunk_size=2)
    json_bytes = (SAMPLES_DIR / "supplier_catalog.json").read_bytes()

    report = await service.ingest_json(json_bytes, schema_version="2.0")
    assert report.status == "partial"
    assert report.total_rows == 5
    assert report.error_rows == 2
    assert report.valid_rows == 3
    assert report.duplicate_sku_rows == 1  # ATL-MONITOR-27 appears in batch 0 and batch 1

    ndjson_payload = "\n".join(
        [
            json.dumps(
                {
                    "sku": "ATL-NDJ-1",
                    "name": "Item NDJSON 1",
                    "category": "Casa",
                    "price": "59.90",
                    "stock_qty": 10,
                }
            ),
            json.dumps(
                {
                    "sku": "ATL-NDJ-2",
                    "name": "Item NDJSON 2",
                    "category": "Casa",
                    "price": "79.90",
                    "stock_qty": 15,
                }
            ),
        ]
    ).encode("utf-8")
    ndjson_report = await service.ingest_json(ndjson_payload, schema_version="1.0")
    assert ndjson_report.status == "completed"
    assert ndjson_report.total_rows == 2
    assert ndjson_report.valid_rows == 2


async def test_file_level_idempotency_skips_reingestion(db_manager: DatabaseManager) -> None:
    service = CatalogIngestionService(db=db_manager, chunk_size=10)
    csv_bytes = (SAMPLES_DIR / "supplier_catalog.csv").read_bytes()

    first = await service.ingest_csv(csv_bytes)
    second = await service.ingest_csv(csv_bytes)

    assert first.deduplicated_by_file is False
    assert second.deduplicated_by_file is True
    assert second.status == "duplicate_skipped"
    assert second.job_id == first.job_id
    assert second.valid_rows == first.valid_rows

    products = await service.list_products()
    assert products.total == 4


async def test_broker_redelivery_and_dlq_handling(db_manager: DatabaseManager) -> None:
    broker = InMemoryAsyncBroker()
    service = CatalogIngestionService(
        db=db_manager, broker=broker, chunk_size=2, max_retries=2
    )
    payload = json.dumps(
        [
            {
                "sku": "ATL-MSG-1",
                "name": "Produto Fila 1",
                "category": "Redes",
                "price": "199.00",
                "stock_qty": 10,
            },
            {
                "sku": "ATL-MSG-2",
                "name": "Produto Fila 2",
                "category": "Redes",
                "price": "299.00",
                "stock_qty": 20,
            },
        ]
    ).encode("utf-8")

    report = await service.ingest_json(payload, async_via_broker=True)
    assert report.status == "completed"
    assert broker.published_count == 1

    # Simulate broker redelivery of the exact same batch message
    redelivered_msg = CatalogBatchMessage(
        message_id=f"{report.job_id}:0",
        job_id=report.job_id,
        idempotency_key=report.idempotency_key,
        source_format="json",
        schema_version="1.0",
        batch_index=0,
        start_row=1,
        rows=[
            (
                1,
                {
                    "sku": "ATL-MSG-1",
                    "name": "Produto Fila 1",
                    "category": "Redes",
                    "price": "199.00",
                    "stock_qty": 10,
                },
            )
        ],
    )
    await broker.requeue_for_redelivery(redelivered_msg)
    await broker.consume_batches(service.process_batch_message)

    job_status = await service.get_job_status(report.job_id)
    assert job_status is not None
    assert job_status.total_rows == 2
    assert job_status.checkpoints_committed == 1
    assert broker.redelivered_count == 1

    # Verify DLQ routing after max_retries on poison handler failure
    async def _always_fail(_msg: CatalogBatchMessage) -> None:
        raise RuntimeError("transient broker downstream failure")

    await broker.publish_batch(redelivered_msg)
    await broker.consume_batches(_always_fail, max_retries=2)
    assert len(broker.dlq) == 1
    assert broker.dlq[0][0].attempt == 2


async def test_checkpoint_resume_after_mid_batch_crash(db_manager: DatabaseManager) -> None:
    service = CatalogIngestionService(db=db_manager, chunk_size=2)
    items = [
        {
            "sku": f"ATL-CHK-{i:02d}",
            "name": f"Produto Checkpoint {i}",
            "category": "Armazenamento",
            "price": f"{50 + i:.2f}",
            "stock_qty": i * 2,
        }
        for i in range(1, 6)
    ]
    payload = json.dumps(items).encode("utf-8")

    with pytest.raises(SimulatedCrashError):
        await service.ingest_json(payload, crash_after_batch=0)

    # Batch 0 (2 rows) must already be committed via checkpoint
    products_mid = await service.list_products()
    assert products_mid.total == 2

    async with db_manager.session() as session:
        checkpoints = (await session.execute(select(IngestionCheckpoint))).scalars().all()
        assert len(checkpoints) == 1
        assert checkpoints[0].batch_index == 0
        crashed_job_id = checkpoints[0].job_id

    # Re-ingest same file: automatically resumes from last checkpoint without duplicating batch 0
    resumed_report = await service.ingest_json(payload, resume_job_id=crashed_job_id)
    assert resumed_report.job_id == crashed_job_id
    assert resumed_report.status == "completed"
    assert resumed_report.total_rows == 5
    assert resumed_report.valid_rows == 5
    assert resumed_report.last_checkpoint_batch == 2

    products_final = await service.list_products()
    assert products_final.total == 5


async def test_concurrent_ingestion_safety(db_manager: DatabaseManager) -> None:
    service = CatalogIngestionService(db=db_manager, chunk_size=25)

    def _make_payload(tag: str, offset: int) -> bytes:
        rows = [
            {
                "sku": f"ATL-SHARED-{i:03d}",
                "name": f"Produto Concorrente {i} ({tag})",
                "category": "Hardware",
                "price": f"{100 + offset + i:.2f}",
                "stock_qty": 10 + i,
            }
            for i in range(1, 31)
        ]
        return json.dumps(rows).encode("utf-8")

    reports = await asyncio.gather(
        service.ingest_json(_make_payload("A", 1)),
        service.ingest_json(_make_payload("B", 2)),
        service.ingest_json(_make_payload("C", 3)),
    )
    assert all(r.status == "completed" for r in reports)

    async with db_manager.session() as session:
        total_products = (
            await session.execute(select(func.count(NormalizedProduct.id)))
        ).scalar_one()
        assert total_products == 30


async def test_fastapi_endpoints_end_to_end(tmp_path: Path) -> None:
    db_file = tmp_path / "api_e2e.db"
    app = create_app(
        Settings(
            database_url=f"sqlite+aiosqlite:///{db_file}",
            chunk_size=3,
        )
    )

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["status"] == "ok"

            csv_bytes = (SAMPLES_DIR / "supplier_catalog.csv").read_bytes()
            csv_resp = await client.post(
                "/api/v1/ingest/csv",
                files={"file": ("supplier_catalog.csv", csv_bytes, "text/csv")},
            )
            assert csv_resp.status_code == 200
            csv_data = csv_resp.json()
            assert csv_data["status"] == "partial"
            assert csv_data["error_rows"] == 3

            json_bytes = (SAMPLES_DIR / "supplier_catalog.json").read_bytes()
            json_resp = await client.post(
                "/api/v2/ingest/json",
                content=json_bytes,
                headers={"Content-Type": "application/json"},
            )
            assert json_resp.status_code == 200
            json_data = json_resp.json()
            assert json_data["schema_version"] == "2.0"
            assert json_data["valid_rows"] == 3

            job_resp = await client.get(f"/api/jobs/{csv_data['job_id']}")
            assert job_resp.status_code == 200
            assert job_resp.json()["checkpoints_committed"] >= 2

            missing_job = await client.get("/api/jobs/job-does-not-exist")
            assert missing_job.status_code == 404

            products_resp = await client.get("/api/products", params={"category": "Monitores"})
            assert products_resp.status_code == 200
            assert products_resp.json()["total"] == 1
            assert products_resp.json()["items"][0]["sku"] == "ATL-MONITOR-27"

            bench_resp = await client.get("/api/benchmark/profile", params={"rows": 300})
            assert bench_resp.status_code == 200
            assert bench_resp.json()["synthetic_rows"] == 300
            assert bench_resp.json()["throughput_rows_per_sec"] > 0


def test_alembic_migration_upgrade_head(tmp_path: Path) -> None:
    db_file = tmp_path / "alembic_test.db"
    cfg = Config(str(ROOT_DIR / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT_DIR / "alembic"))
    cfg.set_main_option("sqlalchemy.url", f"sqlite+aiosqlite:///{db_file}")
    command.upgrade(cfg, "head")
    assert db_file.exists()
