from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from catalog_ingestion.database import DatabaseManager  # noqa: E402
from catalog_ingestion.service import CatalogIngestionService  # noqa: E402


def build_synthetic_csv(total_rows: int) -> bytes:
    lines = ["sku,name,description,category,price,currency,stock_qty,supplier_code"]
    for idx in range(1, total_rows + 1):
        price = "0.00" if idx % 100 == 0 else f"{(24.90 + (idx % 200)):.2f}"
        lines.append(
            f"ATL-CSV-{idx:06d},Produto Atlântico {idx},Item sintético #{idx},"
            f"Categoria {idx % 12},{price},BRL,{idx % 150},ATLANTICO"
        )
    return "\n".join(lines).encode("utf-8")


def build_synthetic_json(total_rows: int) -> bytes:
    items = []
    for idx in range(1, total_rows + 1):
        price = "-5.00" if idx % 100 == 0 else f"{(39.90 + (idx % 300)):.2f}"
        items.append(
            {
                "schema_version": "2.0",
                "sku": f"ATL-JSON-{idx:06d}",
                "name": f"Produto JSON Atlântico {idx}",
                "category": f"Categoria {idx % 10}",
                "brand": "Atlântico Pro",
                "ean": f"789{idx:010d}",
                "price": price,
                "currency": "BRL",
                "stock_qty": idx % 100,
                "supplier_code": "ATLANTICO",
                "tags": ["benchmark", "atlantico"],
                "active": True,
            }
        )
    return json.dumps({"items": items}).encode("utf-8")


async def run_profile(rows: int = 5000, chunk_size: int = 500) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "profile.db"
        db = DatabaseManager(f"sqlite+aiosqlite:///{db_path}")
        await db.init_db()
        service = CatalogIngestionService(db=db, chunk_size=chunk_size)

        csv_bytes = build_synthetic_csv(rows)
        tracemalloc.start()
        t0 = time.perf_counter()
        csv_report = await service.ingest_csv(csv_bytes)
        csv_elapsed = time.perf_counter() - t0
        _, csv_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        json_bytes = build_synthetic_json(rows)
        tracemalloc.start()
        t1 = time.perf_counter()
        json_report = await service.ingest_json(json_bytes, schema_version="2.0")
        json_elapsed = time.perf_counter() - t1
        _, json_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        await db.dispose()

    print("=== Fornecedores Atlântico — Catalog Ingestion Benchmark ===")
    print(f"Rows per format: {rows} | Chunk size: {chunk_size}")
    print(
        f"CSV  : {csv_elapsed:.3f}s | {rows / csv_elapsed:,.1f} rows/s | "
        f"peak={csv_peak / (1024 * 1024):.2f} MiB | "
        f"valid={csv_report.valid_rows} errors={csv_report.error_rows}"
    )
    print(
        f"JSON : {json_elapsed:.3f}s | {rows / json_elapsed:,.1f} rows/s | "
        f"peak={json_peak / (1024 * 1024):.2f} MiB | "
        f"valid={json_report.valid_rows} errors={json_report.error_rows}"
    )


if __name__ == "__main__":
    asyncio.run(run_profile())
