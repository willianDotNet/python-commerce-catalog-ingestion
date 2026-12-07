from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from sqlalchemy import text

from catalog_ingestion.broker import InMemoryAsyncBroker, MessageBroker, RabbitMQBroker
from catalog_ingestion.config import Settings, get_settings
from catalog_ingestion.contracts import (
    BenchmarkProfileResponse,
    IngestionReport,
    JobStatusResponse,
    ProductListResponse,
)
from catalog_ingestion.database import DatabaseManager
from catalog_ingestion.service import CatalogIngestionService
from catalog_ingestion.telemetry import CatalogTelemetry


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    runtime_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db = DatabaseManager(runtime_settings.database_url)
        await db.init_db()
        telemetry = CatalogTelemetry(
            service_name=runtime_settings.service_name,
            enable_console_export=runtime_settings.enable_otel_console_export,
        )
        broker: MessageBroker
        if runtime_settings.use_in_memory_broker:
            broker = InMemoryAsyncBroker()
        else:
            broker = RabbitMQBroker(runtime_settings.rabbitmq_url)

        service = CatalogIngestionService(
            db=db,
            broker=broker,
            telemetry=telemetry,
            chunk_size=runtime_settings.chunk_size,
            max_retries=runtime_settings.max_retries,
        )
        app.state.settings = runtime_settings
        app.state.db = db
        app.state.telemetry = telemetry
        app.state.broker = broker
        app.state.service = service
        try:
            yield
        finally:
            await broker.close()
            telemetry.shutdown()
            await db.dispose()

    app = FastAPI(
        title="Fornecedores Atlântico — Catalog Ingestion Service",
        version="0.2.0",
        description="Idempotent CSV/JSON supplier catalog ingestion and query API.",
        lifespan=lifespan,
    )

    def get_service(request: Request) -> CatalogIngestionService:
        svc: CatalogIngestionService = request.app.state.service
        return svc

    def get_db(request: Request) -> DatabaseManager:
        db: DatabaseManager = request.app.state.db
        return db

    @app.get("/health")
    async def health(db: DatabaseManager = Depends(get_db)) -> dict[str, str]:
        async with db.session() as session:
            await session.execute(text("SELECT 1"))
        return {
            "status": "ok",
            "service": runtime_settings.service_name,
            "database": "connected",
        }

    async def _extract_payload(request: Request) -> bytes:
        content_type = request.headers.get("content-type", "")
        if "multipart/form-data" in content_type:
            form = await request.form()
            upload = form.get("file")
            if upload is None or isinstance(upload, str):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Multipart request must include a 'file' field.",
                )
            return await upload.read()
        body = await request.body()
        if not body:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Request payload cannot be empty.",
            )
        return body

    @app.post("/api/v1/ingest/csv", response_model=IngestionReport)
    async def ingest_csv_v1(
        request: Request,
        async_mode: bool = Query(default=False),
        resume_job_id: str | None = Query(default=None),
        schema_version: Literal["1.0", "2.0"] = Query(default="1.0"),
        service: CatalogIngestionService = Depends(get_service),
    ) -> IngestionReport:
        payload = await _extract_payload(request)
        return await service.ingest_csv(
            payload,
            schema_version=schema_version,
            async_via_broker=async_mode,
            resume_job_id=resume_job_id,
        )

    @app.post("/api/v1/ingest/json", response_model=IngestionReport)
    async def ingest_json_v1(
        request: Request,
        async_mode: bool = Query(default=False),
        resume_job_id: str | None = Query(default=None),
        service: CatalogIngestionService = Depends(get_service),
    ) -> IngestionReport:
        payload = await _extract_payload(request)
        try:
            return await service.ingest_json(
                payload,
                schema_version="1.0",
                async_via_broker=async_mode,
                resume_job_id=resume_job_id,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(exc),
            ) from exc

    @app.post("/api/v2/ingest/json", response_model=IngestionReport)
    async def ingest_json_v2(
        request: Request,
        async_mode: bool = Query(default=False),
        resume_job_id: str | None = Query(default=None),
        service: CatalogIngestionService = Depends(get_service),
    ) -> IngestionReport:
        payload = await _extract_payload(request)
        try:
            return await service.ingest_json(
                payload,
                schema_version="2.0",
                async_via_broker=async_mode,
                resume_job_id=resume_job_id,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(exc),
            ) from exc

    @app.get("/api/jobs/{job_id}", response_model=JobStatusResponse)
    async def get_job(
        job_id: str,
        service: CatalogIngestionService = Depends(get_service),
    ) -> JobStatusResponse:
        job = await service.get_job_status(job_id)
        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job {job_id} not found",
            )
        return job

    @app.get("/api/products", response_model=ProductListResponse)
    async def list_products(
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        category: str | None = Query(default=None),
        sku: str | None = Query(default=None),
        supplier_code: str | None = Query(default=None),
        active: bool | None = Query(default=None),
        service: CatalogIngestionService = Depends(get_service),
    ) -> ProductListResponse:
        return await service.list_products(
            limit=limit,
            offset=offset,
            category=category,
            sku=sku,
            supplier_code=supplier_code,
            active=active,
        )

    @app.get("/api/benchmark/profile", response_model=BenchmarkProfileResponse)
    async def benchmark_profile(
        rows: int = Query(default=1000, ge=100, le=10000),
        service: CatalogIngestionService = Depends(get_service),
    ) -> BenchmarkProfileResponse:
        return await service.run_benchmark_profile(synthetic_rows=rows)

    return app


app = create_app()
