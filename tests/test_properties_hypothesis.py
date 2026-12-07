from __future__ import annotations

import string
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from catalog_ingestion.contracts import (
    CatalogItemV1,
    canonicalize_sku,
    normalize_decimal_price,
)
from catalog_ingestion.database import DatabaseManager
from catalog_ingestion.service import CatalogIngestionService

_VALID_SKU_CHARS = string.ascii_letters + string.digits + "-_ "


@given(
    prefix=st.text(alphabet=string.ascii_letters + string.digits, min_size=1, max_size=4),
    middle=st.text(alphabet=_VALID_SKU_CHARS, min_size=1, max_size=24),
    suffix=st.text(alphabet=string.ascii_letters + string.digits, min_size=1, max_size=4),
)
def test_canonicalize_sku_is_idempotent(prefix: str, middle: str, suffix: str) -> None:
    raw = f"  {prefix}{middle}{suffix}  "
    first = canonicalize_sku(raw)
    second = canonicalize_sku(first)
    assert first == second
    assert first == first.upper()
    assert " " not in first
    assert "_" not in first
    assert "--" not in first


@given(
    amount=st.decimals(
        min_value=Decimal("0.01"),
        max_value=Decimal("999999.99"),
        allow_nan=False,
        allow_infinity=False,
        places=4,
    )
)
def test_normalize_decimal_price_positivity_and_scale(amount: Decimal) -> None:
    normalized = normalize_decimal_price(amount)
    assert normalized > Decimal("0.00")
    assert normalized.as_tuple().exponent == -2
    assert normalize_decimal_price(str(normalized)) == normalized


@given(
    bad_amount=st.decimals(
        min_value=Decimal("-10000"),
        max_value=Decimal("0.004"),
        allow_nan=False,
        allow_infinity=False,
        places=4,
    )
)
def test_normalize_decimal_price_rejects_non_positive(bad_amount: Decimal) -> None:
    with pytest.raises(ValueError, match="strictly positive"):
        normalize_decimal_price(bad_amount)


@given(
    raw_row=st.dictionaries(
        keys=st.text(min_size=1, max_size=16),
        values=st.one_of(
            st.none(),
            st.booleans(),
            st.integers(min_value=-1000, max_value=1000),
            st.floats(allow_nan=True, allow_infinity=True),
            st.text(max_size=32),
        ),
        max_size=10,
    )
)
def test_arbitrary_row_validation_never_crashes_batch_validator(
    raw_row: dict[str, Any],
) -> None:
    db = DatabaseManager("sqlite+aiosqlite:///:memory:")
    service = CatalogIngestionService(db=db)
    valid_map, errors, dupes = service._validate_batch_rows(
        [(1, raw_row)], default_schema_version="1.0"
    )
    assert len(valid_map) + len(errors) + dupes == 1
    for record in valid_map.values():
        assert record.price > Decimal("0.00")
        assert record.sku == canonicalize_sku(record.sku)


@given(
    sku_seed=st.text(alphabet=string.ascii_uppercase + string.digits, min_size=3, max_size=12),
    price=st.decimals(
        min_value=Decimal("1.00"),
        max_value=Decimal("5000.00"),
        allow_nan=False,
        allow_infinity=False,
        places=2,
    ),
    stock=st.integers(min_value=0, max_value=10000),
)
def test_catalog_item_v1_round_trip_invariants(
    sku_seed: str, price: Decimal, stock: int
) -> None:
    item = CatalogItemV1(
        sku=f"atl_{sku_seed}",
        name="Produto Teste Atlântico",
        category="  Eletrônicos   Portáteis ",
        price=price,
        stock_qty=stock,
    )
    normalized = item.to_normalized()
    assert normalized.sku == f"ATL-{sku_seed}"
    assert normalized.category == "Eletrônicos Portáteis"
    assert normalized.price == price
    assert normalized.stock_qty == stock
