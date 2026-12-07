from __future__ import annotations

import re
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

_SKU_COLLAPSE_RE = re.compile(r"[\s_]+")
_SKU_VALID_RE = re.compile(r"^[A-Z0-9][A-Z0-9\-]{1,63}$")
_EAN_VALID_RE = re.compile(r"^(?:\d{8}|\d{12,14})$")
_PRICE_QUANT = Decimal("0.01")


def canonicalize_sku(raw_sku: str) -> str:
    """Canonicalize SKU to uppercase hyphen-separated identifier.

    This transformation is strictly idempotent:
    ``canonicalize_sku(canonicalize_sku(s)) == canonicalize_sku(s)``.
    """
    cleaned = _SKU_COLLAPSE_RE.sub("-", raw_sku.strip()).upper()
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip("-")
    if not _SKU_VALID_RE.match(cleaned):
        raise ValueError(
            "SKU must be 2-64 alphanumeric/hyphen chars starting with an alphanumeric char"
        )
    return cleaned


def normalize_decimal_price(
    raw_value: Decimal | int | float | str,
    *,
    allow_zero_or_negative: bool = False,
) -> Decimal:
    """Parse and quantize monetary amounts using Decimal ROUND_HALF_UP."""
    if isinstance(raw_value, bool):
        raise ValueError("Price cannot be a boolean")
    try:
        dec = raw_value if isinstance(raw_value, Decimal) else Decimal(str(raw_value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid decimal value: {raw_value!r}") from exc

    if not dec.is_finite():
        raise ValueError("Price must be a finite number")

    quantized = dec.quantize(_PRICE_QUANT, rounding=ROUND_HALF_UP)
    if not allow_zero_or_negative and quantized <= Decimal("0.00"):
        raise ValueError("Price must be strictly positive (> 0.00)")
    return quantized


def normalize_category(raw_category: str) -> str:
    """Collapse excess whitespace and normalize category naming."""
    cleaned = " ".join(raw_category.strip().split())
    if len(cleaned) < 2 or len(cleaned) > 100:
        raise ValueError("Category must be between 2 and 100 characters")
    return cleaned


class ProductVariant(BaseModel):
    """Product variant contract with SKU canonicalization and price delta check."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    variant_sku: str
    name: str = Field(min_length=1, max_length=120)
    attributes: dict[str, str] = Field(default_factory=dict)
    price_delta: Decimal = Field(default=Decimal("0.00"))
    stock_qty: int = Field(default=0, ge=0)

    @field_validator("variant_sku", mode="before")
    @classmethod
    def _validate_variant_sku(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("variant_sku must be a string")
        return canonicalize_sku(value)

    @field_validator("price_delta", mode="before")
    @classmethod
    def _validate_price_delta(cls, value: Any) -> Decimal:
        if value is None or value == "":
            return Decimal("0.00")
        return normalize_decimal_price(value, allow_zero_or_negative=True)


class NormalizedCatalogRecord(BaseModel):
    """Internal canonical representation shared across schema versions."""

    model_config = ConfigDict(frozen=True)

    sku: str
    name: str
    description: str | None
    category: str
    brand: str | None
    ean: str | None
    price: Decimal
    currency: str
    stock_qty: int
    supplier_code: str
    variants: list[dict[str, Any]]
    tags: list[str]
    schema_version: str
    active: bool


class _CatalogItemBase(BaseModel):
    """Shared validation logic for versioned catalog item contracts."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    sku: str
    name: str = Field(min_length=2, max_length=200)
    description: str | None = Field(default=None, max_length=2000)
    category: str
    price: Decimal
    currency: Literal["BRL", "USD", "EUR"] = "BRL"
    stock_qty: int = Field(default=0, ge=0)
    supplier_code: str = Field(default="ATLANTICO", min_length=2, max_length=40)
    variants: list[ProductVariant] = Field(default_factory=list)

    @field_validator("sku", mode="before")
    @classmethod
    def _validate_sku(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("sku must be a string")
        return canonicalize_sku(value)

    @field_validator("category", mode="before")
    @classmethod
    def _validate_category(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("category must be a string")
        return normalize_category(value)

    @field_validator("price", mode="before")
    @classmethod
    def _validate_price(cls, value: Any) -> Decimal:
        if not isinstance(value, (Decimal, int, float, str)):
            raise ValueError("price must be a numeric or decimal string value")
        return normalize_decimal_price(value, allow_zero_or_negative=False)

    @field_validator("currency", mode="before")
    @classmethod
    def _validate_currency(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("currency must be a string")
        return value.strip().upper()

    @field_validator("supplier_code", mode="before")
    @classmethod
    def _validate_supplier(cls, value: Any) -> str:
        if value is None or value == "":
            return "ATLANTICO"
        if not isinstance(value, str):
            raise ValueError("supplier_code must be a string")
        return value.strip().upper()

    @field_validator("description", mode="before")
    @classmethod
    def _empty_desc_to_none(cls, value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return str(value)

    @model_validator(mode="after")
    def _validate_variants_consistency(self) -> _CatalogItemBase:
        seen: set[str] = set()
        for variant in self.variants:
            if variant.variant_sku == self.sku:
                raise ValueError("variant_sku cannot duplicate parent product sku")
            if variant.variant_sku in seen:
                raise ValueError(f"Duplicate variant_sku within product: {variant.variant_sku}")
            seen.add(variant.variant_sku)
            if self.price + variant.price_delta <= Decimal("0.00"):
                raise ValueError(
                    f"Effective variant price must remain > 0.00 for {variant.variant_sku}"
                )
        return self


class CatalogItemV1(_CatalogItemBase):
    """Version 1.0 supplier catalog item contract."""

    schema_version: Literal["1.0"] = "1.0"

    def to_normalized(self) -> NormalizedCatalogRecord:
        return NormalizedCatalogRecord(
            sku=self.sku,
            name=self.name,
            description=self.description,
            category=self.category,
            brand=None,
            ean=None,
            price=self.price,
            currency=self.currency,
            stock_qty=self.stock_qty,
            supplier_code=self.supplier_code,
            variants=[v.model_dump(mode="json") for v in self.variants],
            tags=[],
            schema_version=self.schema_version,
            active=True,
        )


class CatalogItemV2(_CatalogItemBase):
    """Version 2.0 supplier catalog item contract with brand, EAN, tags, and status."""

    schema_version: Literal["2.0"] = "2.0"
    brand: str = Field(min_length=1, max_length=100)
    ean: str | None = None
    tags: list[str] = Field(default_factory=list)
    active: bool = True

    @field_validator("ean", mode="before")
    @classmethod
    def _validate_ean(cls, value: Any) -> str | None:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        cleaned = str(value).strip()
        if not _EAN_VALID_RE.match(cleaned):
            raise ValueError("EAN must contain 8 or 12-14 numeric digits")
        return cleaned

    @field_validator("tags", mode="before")
    @classmethod
    def _validate_tags(cls, value: Any) -> list[str]:
        if value is None or value == "":
            return []
        if isinstance(value, str):
            return [part.strip().lower() for part in value.split(",") if part.strip()]
        if isinstance(value, list):
            return [str(part).strip().lower() for part in value if str(part).strip()]
        raise ValueError("tags must be a list of strings or comma-separated string")

    def to_normalized(self) -> NormalizedCatalogRecord:
        return NormalizedCatalogRecord(
            sku=self.sku,
            name=self.name,
            description=self.description,
            category=self.category,
            brand=self.brand,
            ean=self.ean,
            price=self.price,
            currency=self.currency,
            stock_qty=self.stock_qty,
            supplier_code=self.supplier_code,
            variants=[v.model_dump(mode="json") for v in self.variants],
            tags=list(dict.fromkeys(self.tags)),
            schema_version=self.schema_version,
            active=self.active,
        )


CatalogItem = Annotated[CatalogItemV1 | CatalogItemV2, Field(discriminator="schema_version")]


class CatalogBatchMessage(BaseModel):
    """Async broker message carrying one bounded batch of raw supplier rows."""

    message_id: str
    job_id: str
    idempotency_key: str
    source_format: Literal["csv", "json"]
    schema_version: Literal["1.0", "2.0"] = "1.0"
    batch_index: int = Field(ge=0)
    start_row: int = Field(ge=1)
    rows: list[tuple[int, dict[str, Any]]]
    attempt: int = Field(default=1, ge=1)


class RowError(BaseModel):
    """Per-row validation or parse error entry."""

    row_number: int
    raw_sku: str | None = None
    error_code: str
    message: str
    raw_payload: dict[str, Any] | None = None


class IngestionReport(BaseModel):
    """Result summary for an ingestion request."""

    job_id: str
    idempotency_key: str
    source_format: Literal["csv", "json"]
    schema_version: Literal["1.0", "2.0"]
    status: Literal["completed", "partial", "failed", "duplicate_skipped", "in_progress"]
    total_rows: int
    valid_rows: int
    inserted_or_updated_rows: int
    duplicate_sku_rows: int
    error_rows: int
    last_checkpoint_batch: int
    deduplicated_by_file: bool = False
    errors: list[RowError] = Field(default_factory=list)


class NormalizedProductResponse(BaseModel):
    """Public REST response model for a published normalized catalog product."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    sku: str
    name: str
    description: str | None
    category: str
    brand: str | None
    ean: str | None
    price: Decimal
    currency: str
    stock_qty: int
    supplier_code: str
    variants: list[dict[str, Any]]
    tags: list[str]
    schema_version: str
    active: bool
    updated_at: datetime


class ProductListResponse(BaseModel):
    """Paginated normalized products response."""

    items: list[NormalizedProductResponse]
    total: int
    limit: int
    offset: int


class JobStatusResponse(BaseModel):
    """Detailed job and checkpoint status."""

    job_id: str
    idempotency_key: str
    source_format: str
    schema_version: str
    status: str
    total_rows: int
    valid_rows: int
    inserted_or_updated_rows: int
    duplicate_sku_rows: int
    error_rows: int
    last_checkpoint_batch: int
    checkpoints_committed: int
    errors: list[RowError]
    created_at: datetime
    updated_at: datetime


class BenchmarkProfileResponse(BaseModel):
    """In-process profiling and telemetry snapshot."""

    synthetic_rows: int
    chunk_size: int
    duration_ms: float
    throughput_rows_per_sec: float
    peak_traced_memory_mb: float
    telemetry_processed_rows: int
    telemetry_error_rows: int
    telemetry_avg_batch_latency_ms: float
