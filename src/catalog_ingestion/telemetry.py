from __future__ import annotations

from dataclasses import dataclass, field
from threading import Lock

from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    ConsoleSpanExporter,
    SimpleSpanProcessor,
)
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


@dataclass
class TelemetryMetricsSnapshot:
    """Thread-safe snapshot of recorded ingestion metrics."""

    processed_rows: int = 0
    error_rows: int = 0
    batches_committed: int = 0
    total_batch_latency_ms: float = 0.0
    max_batch_latency_ms: float = 0.0
    memory_peak_bytes: int = 0

    @property
    def avg_batch_latency_ms(self) -> float:
        if self.batches_committed == 0:
            return 0.0
        return round(self.total_batch_latency_ms / self.batches_committed, 3)


@dataclass
class CatalogTelemetry:
    """OpenTelemetry Tracer and Meter instrumentation for catalog ingestion."""

    service_name: str = "fornecedores-atlantico-catalog-ingestion"
    enable_console_export: bool = False
    span_exporter: InMemorySpanExporter = field(default_factory=InMemorySpanExporter)
    metric_reader: InMemoryMetricReader = field(default_factory=InMemoryMetricReader)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False)
    _snapshot: TelemetryMetricsSnapshot = field(
        default_factory=TelemetryMetricsSnapshot, init=False, repr=False
    )

    def __post_init__(self) -> None:
        resource = Resource.create({"service.name": self.service_name})

        self.tracer_provider = TracerProvider(resource=resource)
        self.tracer_provider.add_span_processor(SimpleSpanProcessor(self.span_exporter))
        if self.enable_console_export:
            self.tracer_provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))

        self.meter_provider = MeterProvider(
            resource=resource,
            metric_readers=[self.metric_reader],
        )

        # Bind local providers directly so tests stay isolated per instance
        self.tracer: trace.Tracer = self.tracer_provider.get_tracer("catalog_ingestion")
        self.meter: metrics.Meter = self.meter_provider.get_meter("catalog_ingestion")

        self.processed_rows_counter = self.meter.create_counter(
            name="catalog.ingestion.rows.processed",
            unit="1",
            description="Number of valid catalog rows processed and persisted.",
        )
        self.error_rows_counter = self.meter.create_counter(
            name="catalog.ingestion.rows.errors",
            unit="1",
            description="Number of invalid catalog rows recorded in error reports.",
        )
        self.batch_latency_histogram = self.meter.create_histogram(
            name="catalog.ingestion.batch.duration_ms",
            unit="ms",
            description="Batch processing and database commit latency in milliseconds.",
        )
        self.memory_peak_histogram = self.meter.create_histogram(
            name="catalog.ingestion.memory.peak_bytes",
            unit="By",
            description="Peak traced Python memory allocation during ingestion.",
        )

    def record_batch(
        self,
        *,
        source_format: str,
        schema_version: str,
        processed_rows: int,
        error_rows: int,
        latency_ms: float,
        memory_peak_bytes: int,
    ) -> None:
        """Record OpenTelemetry metrics and update in-process snapshot."""
        attrs = {
            "source_format": source_format,
            "schema_version": schema_version,
        }
        if processed_rows > 0:
            self.processed_rows_counter.add(processed_rows, attributes=attrs)
        if error_rows > 0:
            self.error_rows_counter.add(error_rows, attributes=attrs)
        self.batch_latency_histogram.record(latency_ms, attributes=attrs)
        self.memory_peak_histogram.record(memory_peak_bytes, attributes=attrs)

        with self._lock:
            self._snapshot.processed_rows += processed_rows
            self._snapshot.error_rows += error_rows
            self._snapshot.batches_committed += 1
            self._snapshot.total_batch_latency_ms += latency_ms
            self._snapshot.max_batch_latency_ms = max(
                self._snapshot.max_batch_latency_ms, latency_ms
            )
            self._snapshot.memory_peak_bytes = max(
                self._snapshot.memory_peak_bytes, memory_peak_bytes
            )

    def snapshot(self) -> TelemetryMetricsSnapshot:
        """Return a consistent copy of the recorded metric counters."""
        with self._lock:
            return TelemetryMetricsSnapshot(
                processed_rows=self._snapshot.processed_rows,
                error_rows=self._snapshot.error_rows,
                batches_committed=self._snapshot.batches_committed,
                total_batch_latency_ms=self._snapshot.total_batch_latency_ms,
                max_batch_latency_ms=self._snapshot.max_batch_latency_ms,
                memory_peak_bytes=self._snapshot.memory_peak_bytes,
            )

    def shutdown(self) -> None:
        """Flush and shutdown providers."""
        self.tracer_provider.shutdown()
        self.meter_provider.shutdown()
