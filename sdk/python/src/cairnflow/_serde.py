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


def _patch_cairn_hooks(orig: Any, dumped: Any) -> Any:
    """Replaces any nested value exposing ``_cairn_to_json`` inside a Pydantic
    ``model_dump(mode="json")`` output while preserving ``Field(exclude=True)``,
    ``serialize_by_alias``, ``@computed_field``, ``RootModel``, and native Pydantic
    serializers (``datetime``, ``UUID``, ``Decimal``, ``@field_serializer``)."""
    to_cairn = getattr(orig, "_cairn_to_json", None)
    if callable(to_cairn):
        return to_cairn()
    if isinstance(orig, dict) and isinstance(dumped, dict):
        return {
            k: _patch_cairn_hooks(orig[k], v) if k in orig else v
            for k, v in dumped.items()
        }
    if isinstance(orig, (list, tuple)) and isinstance(dumped, list) and len(orig) == len(dumped):
        return [_patch_cairn_hooks(o, d) for o, d in zip(orig, dumped)]
    if dataclasses.is_dataclass(orig) and not isinstance(orig, type) and isinstance(dumped, dict):
        out = dict(dumped)
        for f in dataclasses.fields(orig):
            if f.name in out:
                out[f.name] = _patch_cairn_hooks(getattr(orig, f.name), out[f.name])
        return out
    fields = getattr(type(orig), "model_fields", None)
    if isinstance(fields, dict):
        # RootModel: single "root" field serialized unwrapped by Pydantic.
        if list(fields.keys()) == ["root"] and hasattr(orig, "root") and not (
            isinstance(dumped, dict) and "root" in dumped
        ):
            return _patch_cairn_hooks(getattr(orig, "root"), dumped)
        if isinstance(dumped, dict):
            out = dict(dumped)
            for name, finfo in fields.items():
                key = None
                if name in out:
                    key = name
                else:
                    ser_alias = getattr(finfo, "serialization_alias", None)
                    alias = getattr(finfo, "alias", None)
                    if isinstance(ser_alias, str) and ser_alias in out:
                        key = ser_alias
                    elif isinstance(alias, str) and alias in out:
                        key = alias
                if key is not None:
                    out[key] = _patch_cairn_hooks(getattr(orig, name), out[key])
            extra = getattr(orig, "model_extra", None) or {}
            for k, fv in extra.items():
                if k in out:
                    out[k] = _patch_cairn_hooks(fv, out[k])
            return out
    return dumped


def _dump_pydantic(value: Any, dump: Any) -> Any:
    return _patch_cairn_hooks(value, dump(mode="json"))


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
