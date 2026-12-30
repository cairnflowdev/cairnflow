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
        # Pydantic stringifies non-str dict keys (e.g. `int`, `UUID`) in `mode="json"`.
        str_map: dict[str, Any] | None = None
        out_dict: dict[Any, Any] = {}
        for k, v in dumped.items():
            if k in orig:
                out_dict[k] = _patch_cairn_hooks(orig[k], v)
            else:
                if str_map is None:
                    str_map = {str(ok): ov for ok, ov in orig.items()}
                out_dict[k] = _patch_cairn_hooks(str_map[k], v) if k in str_map else v
        return out_dict
    if isinstance(orig, (list, tuple)) and isinstance(dumped, list) and len(orig) == len(dumped):
        return [_patch_cairn_hooks(o, d) for o, d in zip(orig, dumped)]
    if isinstance(orig, (set, frozenset)) and isinstance(dumped, list) and len(orig) == len(dumped):
        # Sets have no guaranteed order across dump/iteration; patch when elements
        # carry `_cairn_to_json`, otherwise preserve Pydantic's JSON representation.
        items = list(orig)
        if any(callable(getattr(o, "_cairn_to_json", None)) for o in items):
            return [_to_plain(o) for o in items]
        return dumped
    if dataclasses.is_dataclass(orig) and not isinstance(orig, type) and isinstance(dumped, dict):
        out = dict(dumped)
        for f in dataclasses.fields(orig):
            if f.name in out:
                out[f.name] = _patch_cairn_hooks(getattr(orig, f.name), out[f.name])
        return out
    cls = type(orig)
    fields = getattr(cls, "model_fields", None)
    if isinstance(fields, dict):
        # Pydantic v2 RootModel exposes `__pydantic_root_model__ = True` (unwrapped dump).
        if getattr(cls, "__pydantic_root_model__", False) and hasattr(orig, "root"):
            return _patch_cairn_hooks(getattr(orig, "root"), dumped)
        if isinstance(dumped, dict):
            out = dict(dumped)
            for name, finfo in fields.items():
                if getattr(finfo, "exclude", False):
                    continue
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
            computed = getattr(cls, "model_computed_fields", None)
            if isinstance(computed, dict):
                for cname, cinfo in computed.items():
                    ckey = None
                    if cname in out:
                        ckey = cname
                    else:
                        calias = getattr(cinfo, "alias", None)
                        if isinstance(calias, str) and calias in out:
                            ckey = calias
                    if ckey is not None:
                        out[ckey] = _patch_cairn_hooks(getattr(orig, cname), out[ckey])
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
