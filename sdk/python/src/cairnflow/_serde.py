# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""JSON on the wire: the same bytes ``JSON.stringify`` produces for the same value.

Values are JSON everywhere (input, output, state, ``ctx.run`` results, call parameters).
Dataclasses and Pydantic models are accepted on the way out; on the way in, a handler
whose input parameter is annotated with a dataclass or a Pydantic model receives one.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from .errors import TerminalError


def _contains_cairn_hook(value: Any) -> bool:
    if callable(getattr(value, "_cairn_to_json", None)):
        return True
    if isinstance(value, dict):
        return any(_contains_cairn_hook(v) for v in value.values())
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_contains_cairn_hook(v) for v in value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return any(_contains_cairn_hook(getattr(value, f.name)) for f in dataclasses.fields(value))
    fields = getattr(type(value), "model_fields", None)
    if isinstance(fields, dict):
        extra = getattr(value, "model_extra", None) or {}
        return any(_contains_cairn_hook(getattr(value, k)) for k in fields) or any(
            _contains_cairn_hook(v) for v in extra.values()
        )
    return False


def _dump_pydantic(value: Any, dump: Any) -> Any:
    fields = getattr(type(value), "model_fields", None)
    if isinstance(fields, dict) and _contains_cairn_hook(value):
        out: dict[str, Any] = {}
        for k in fields:
            fv = getattr(value, k)
            if _contains_cairn_hook(fv):
                out[k] = _to_plain(fv)
            else:
                out[k] = _to_plain(dump(mode="json", include={k})[k])
        extra = getattr(value, "model_extra", None) or {}
        for k, fv in extra.items():
            out[k] = _to_plain(fv)
        return out
    return _to_plain(dump(mode="json"))


def _to_plain(value: Any) -> Any:
    to_cairn = getattr(value, "_cairn_to_json", None)
    if callable(to_cairn):
        return to_cairn()
    if isinstance(value, dict):
        return {k: _to_plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_plain(v) for v in value]
    dump = getattr(value, "model_dump", None)
    if callable(dump):  # Pydantic v2
        return _dump_pydantic(value, dump)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _to_plain(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, (set, frozenset, tuple)):
        return [_to_plain(v) for v in value]
    return value


def _default(value: Any) -> Any:
    to_cairn = getattr(value, "_cairn_to_json", None)
    if callable(to_cairn):
        return to_cairn()
    dump = getattr(value, "model_dump", None)
    if callable(dump):  # Pydantic v2
        return _dump_pydantic(value, dump)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _to_plain(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, (set, frozenset, tuple)):
        return [_to_plain(v) for v in value]
    if isinstance(value, (bytes, bytearray)):
        raise TypeError("bytes are not JSON; encode them (base64) or use ctx.artifact")
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def to_json(value: Any) -> bytes:
    """Compact JSON (``JSON.stringify`` layout). ``NaN``/``Infinity`` are refused: they are
    not JSON, and a runtime or another SDK would fail to read them back."""
    return json.dumps(_to_plain(value), separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=_default).encode(
        "utf-8"
    )


def stream_json(value: Any) -> bytes:
    """JSON of a stream record: never raises (a stream must not break the invocation)."""
    try:
        return to_json(value)
    except (TypeError, ValueError) as e:
        return to_json({"unserializable": str(e)})


def from_json(raw: bytes, what: str) -> Any:
    text = raw.decode("utf-8", errors="replace")
    if not text:
        raise TerminalError(f"{what} is empty, not valid JSON")
    return json.loads(text)


def input_json(raw: bytes) -> Any:
    """Handler input: JSON, or the raw string when it is not JSON (ingress accepts any body)."""
    if not raw:
        return None
    text = raw.decode("utf-8", errors="replace")
    try:
        return json.loads(text)
    except ValueError:
        return text


def coerce(value: Any, annotation: Any) -> Any:
    """Turns parsed JSON into the annotated type when it is a dataclass or a Pydantic model."""
    if annotation is None or value is None or isinstance(annotation, str):
        return value
    from_cairn = getattr(annotation, "_cairn_from_json", None)
    if callable(from_cairn) and isinstance(value, dict):
        return from_cairn(value)
    validate = getattr(annotation, "model_validate", None)
    if callable(validate):
        return validate(value)
    if dataclasses.is_dataclass(annotation) and isinstance(annotation, type) and isinstance(value, dict):
        return annotation(**value)
    return value
