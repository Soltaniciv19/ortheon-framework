"""JSON snapshots and strict schema boundaries for workflow values."""

import json
import math
from typing import cast

from pydantic import BaseModel, TypeAdapter
from pydantic_core import PydanticSerializationError

from ortheon.core.errors import ValueEncodingError

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]


def encode_value(value: object) -> bytes:
    """Detach a JSON-compatible value into an immutable canonical snapshot."""
    try:
        return json.dumps(
            _json_value(value), sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError, PydanticSerializationError) as exc:
        raise ValueEncodingError("Value cannot be represented as finite JSON.") from exc


def decode_value(payload: bytes) -> JsonValue:
    """Read a detached value from an engine-produced JSON snapshot."""
    return cast(JsonValue, json.loads(payload))


def validate_value[T](schema: type[T], value: object) -> T:
    """Validate without coercion, including already constructed model instances."""
    if isinstance(value, BaseModel):
        # Dump warnings can disclose invalid field values before strict validation rejects them.
        value = value.model_dump(mode="python", round_trip=True, warnings=False)
    return TypeAdapter(schema).validate_python(value, strict=True)


def decode_typed[T](schema: type[T], payload: bytes) -> T:
    """Reconstruct the declared type from its committed JSON representation."""
    return TypeAdapter(schema).validate_json(payload, strict=True)


def _json_value(value: object) -> JsonValue:
    if isinstance(value, BaseModel):
        return _json_value(value.model_dump(mode="json", round_trip=True, warnings=False))
    if value is None or type(value) in (bool, int, str):
        return cast(None | bool | int | str, value)
    if type(value) is float and math.isfinite(value):
        return value
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        return {key: _json_value(item) for key, item in value.items()}
    raise TypeError("Unsupported JSON value.")
