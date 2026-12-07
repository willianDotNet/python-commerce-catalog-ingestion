from __future__ import annotations

import codecs
import csv
import hashlib
import io
import json
from collections.abc import Iterator
from typing import Any, BinaryIO, cast

_READ_CHUNK_BYTES = 65_536
_MAX_JSON_OBJECT_BYTES = 4 * 1024 * 1024


def compute_sha256(source: bytes | BinaryIO) -> str:
    """Compute SHA-256 hex digest in bounded memory without reading everything at once."""
    hasher = hashlib.sha256()
    if isinstance(source, bytes):
        hasher.update(source)
        return hasher.hexdigest()

    start_pos = source.tell() if source.seekable() else 0
    while True:
        chunk = source.read(_READ_CHUNK_BYTES)
        if not chunk:
            break
        hasher.update(chunk)
    if source.seekable():
        source.seek(start_pos)
    return hasher.hexdigest()


def _as_binary_stream(source: bytes | BinaryIO) -> tuple[BinaryIO, bool]:
    if isinstance(source, bytes):
        return io.BytesIO(source), True
    return source, False


def _normalize_csv_row(raw_row: dict[str | None, Any]) -> dict[str, Any]:
    """Normalize DictReader row keys and parse inline JSON variants if provided."""
    cleaned: dict[str, Any] = {}
    extra_cols = raw_row.pop(None, None)
    if extra_cols:
        cleaned["__extra_columns"] = extra_cols

    for key, val in raw_row.items():
        if key is None:
            continue
        k = key.strip()
        if not k:
            continue
        if k == "variants":
            if val is None or (isinstance(val, str) and not val.strip()):
                cleaned["variants"] = []
            elif isinstance(val, str):
                try:
                    parsed = json.loads(val)
                except json.JSONDecodeError as exc:
                    cleaned["variants"] = f"__invalid_json__:{exc.msg}"
                else:
                    cleaned["variants"] = parsed
            else:
                cleaned["variants"] = val
        else:
            cleaned[k] = val
    return cleaned


def stream_csv_batches(
    source: bytes | BinaryIO,
    *,
    chunk_size: int = 250,
) -> Iterator[tuple[int, int, list[tuple[int, dict[str, Any]]]]]:
    """Stream CSV rows line-by-line in bounded batches of ``chunk_size``.

    Yields ``(batch_index, start_row, [(row_number, row_dict), ...])``.
    """
    stream, owns_stream = _as_binary_stream(source)
    text_stream = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
    try:
        reader = csv.DictReader(text_stream)
        if reader.fieldnames is None:
            return

        batch: list[tuple[int, dict[str, Any]]] = []
        batch_index = 0
        row_number = 0

        for raw_row in reader:
            # Skip completely blank lines
            if not any(
                v is not None and str(v).strip() != ""
                for v in raw_row.values()
            ):
                continue
            row_number += 1
            batch.append((row_number, _normalize_csv_row(dict(raw_row))))
            if len(batch) >= chunk_size:
                yield batch_index, batch[0][0], batch
                batch_index += 1
                batch = []

        if batch:
            yield batch_index, batch[0][0], batch
    finally:
        text_stream.detach()
        if owns_stream:
            stream.close()


def _skip_ws_and_comma(buf: str, idx: int) -> int:
    length = len(buf)
    while idx < length and buf[idx] in " \t\r\n,":
        idx += 1
    return idx


def _skip_ws(buf: str, idx: int) -> int:
    length = len(buf)
    while idx < length and buf[idx] in " \t\r\n":
        idx += 1
    return idx


def _coerce_json_row(obj: Any) -> dict[str, Any]:
    if isinstance(obj, dict):
        return cast(dict[str, Any], obj)
    return {"__invalid_row_type": type(obj).__name__, "__raw_value": obj}


def stream_json_batches(
    source: bytes | BinaryIO,
    *,
    chunk_size: int = 250,
) -> Iterator[tuple[int, int, list[tuple[int, dict[str, Any]]]]]:
    """Incrementally parse JSON arrays, ``{"items": [...]}`` wrappers, or NDJSON.

    Reads fixed-size byte chunks so large catalogs (10k+ items) do not require
    materializing the entire parsed list in memory at once.
    """
    stream, owns_stream = _as_binary_stream(source)
    decoder = codecs.getincrementaldecoder("utf-8-sig")()
    json_decoder = json.JSONDecoder()

    buf = ""
    eof = False
    mode: str | None = None  # "array" | "ndjson" | "wrapper_seek"
    wrapper_key_found = False

    def _refill() -> bool:
        nonlocal buf, eof
        if eof:
            return False
        raw = stream.read(_READ_CHUNK_BYTES)
        if not raw:
            tail = decoder.decode(b"", final=True)
            if tail:
                buf += tail
            eof = True
            return False
        buf += decoder.decode(raw, final=False)
        return True

    batch: list[tuple[int, dict[str, Any]]] = []
    batch_index = 0
    row_number = 0

    try:
        while not eof and len(buf) < 1024:
            if not _refill():
                break

        idx = _skip_ws(buf, 0)
        while idx >= len(buf) and not eof:
            _refill()
            idx = _skip_ws(buf, idx)

        if idx >= len(buf):
            return

        buf = buf[idx:]
        idx = 0

        if buf[0] == "[":
            mode = "array"
            idx = 1
        elif buf[0] == "{":
            # Peek to see if this is an envelope {"items": [...]} / {"products": [...]}
            # or NDJSON / single object.
            while not eof and '"items"' not in buf and '"products"' not in buf and len(buf) < 4096:
                if "\n" in buf and buf.lstrip().startswith("{"):
                    break
                _refill()
            if '"items"' in buf[:4096] or '"products"' in buf[:4096]:
                mode = "wrapper_seek"
            else:
                mode = "ndjson"
        else:
            raise ValueError("JSON catalog must start with '[' or '{'")

        if mode == "wrapper_seek":
            # Locate the start of the "items" or "products" array inside the outer object
            while True:
                pos_items = buf.find('"items"')
                pos_products = buf.find('"products"')
                candidates = [p for p in (pos_items, pos_products) if p != -1]
                if candidates:
                    key_pos = min(candidates)
                    colon_pos = buf.find(":", key_pos)
                    while colon_pos == -1 and not eof:
                        _refill()
                        colon_pos = buf.find(":", key_pos)
                    if colon_pos == -1:
                        mode = "ndjson"
                        break
                    arr_start = _skip_ws(buf, colon_pos + 1)
                    while arr_start >= len(buf) and not eof:
                        _refill()
                        arr_start = _skip_ws(buf, arr_start)
                    if arr_start < len(buf) and buf[arr_start] == "[":
                        wrapper_key_found = True
                        mode = "array"
                        buf = buf[arr_start + 1 :]
                        idx = 0
                        break
                    mode = "ndjson"
                    break
                if eof:
                    mode = "ndjson"
                    break
                _refill()

        while True:
            if mode == "array":
                idx = _skip_ws_and_comma(buf, idx)
                while idx >= len(buf) and not eof:
                    buf = ""
                    idx = 0
                    _refill()
                    idx = _skip_ws_and_comma(buf, idx)

                if idx >= len(buf):
                    if eof:
                        break
                    continue

                if buf[idx] == "]":
                    break

                while True:
                    try:
                        obj, next_idx = json_decoder.raw_decode(buf, idx)
                        break
                    except json.JSONDecodeError as exc:
                        if eof or len(buf) - idx > _MAX_JSON_OBJECT_BYTES:
                            raise ValueError(
                                f"Malformed JSON item near row {row_number + 1}: {exc.msg}"
                            ) from exc
                        if not _refill() and eof:
                            raise ValueError(
                                f"Incomplete JSON stream near row {row_number + 1}: {exc.msg}"
                            ) from exc

                row_number += 1
                batch.append((row_number, _coerce_json_row(obj)))
                buf = buf[next_idx:]
                idx = 0
            else:
                # NDJSON or single JSON object
                idx = _skip_ws(buf, idx)
                while idx >= len(buf) and not eof:
                    buf = ""
                    idx = 0
                    _refill()
                    idx = _skip_ws(buf, idx)

                if idx >= len(buf):
                    break

                while True:
                    try:
                        obj, next_idx = json_decoder.raw_decode(buf, idx)
                        break
                    except json.JSONDecodeError as exc:
                        if eof or len(buf) - idx > _MAX_JSON_OBJECT_BYTES:
                            raise ValueError(
                                f"Malformed NDJSON object near row {row_number + 1}: {exc.msg}"
                            ) from exc
                        if not _refill() and eof:
                            raise ValueError(
                                f"Incomplete NDJSON stream near row {row_number + 1}: {exc.msg}"
                            ) from exc

                # If an entire wrapper object happened to parse whole, extract its list
                if (
                    isinstance(obj, dict)
                    and not wrapper_key_found
                    and row_number == 0
                    and ("items" in obj or "products" in obj)
                ):
                    raw_items = obj.get("items", obj.get("products"))
                    if isinstance(raw_items, list):
                        for elem in raw_items:
                            row_number += 1
                            batch.append((row_number, _coerce_json_row(elem)))
                            if len(batch) >= chunk_size:
                                yield batch_index, batch[0][0], batch
                                batch_index += 1
                                batch = []
                        buf = buf[next_idx:]
                        idx = 0
                        continue

                row_number += 1
                batch.append((row_number, _coerce_json_row(obj)))
                buf = buf[next_idx:]
                idx = 0

            if len(batch) >= chunk_size:
                yield batch_index, batch[0][0], batch
                batch_index += 1
                batch = []

        if batch:
            yield batch_index, batch[0][0], batch
    finally:
        if owns_stream:
            stream.close()
