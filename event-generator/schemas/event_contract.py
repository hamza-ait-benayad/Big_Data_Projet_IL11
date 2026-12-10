"""Load and apply the event contract in the producer and Silver job."""

import json
import math
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft202012Validator


@lru_cache(maxsize=1)
def event_validator():
    schema_path = Path(__file__).with_name("event_schema.json")
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def normalize_event_ids(event):
    """Promote legacy IDs without mutating the input or replacing top-level values."""
    if not isinstance(event, dict) or not isinstance(event.get("properties"), dict):
        return event

    properties = event["properties"]
    id_fields = properties.keys() & {"user_id", "session_id"}
    if not id_fields:
        return event

    normalized = event.copy()
    attributes = properties.copy()
    for name in id_fields:
        normalized.setdefault(name, attributes.pop(name))
    normalized["properties"] = attributes
    return normalized


def validate_event(event):
    error = next(event_validator().iter_errors(event), None)
    if error is not None:
        raise ValueError(f"Invalid event at {error.json_path}: {error.message}")
    amount = event.get("properties", {}).get("amount")
    if isinstance(amount, float) and not math.isfinite(amount):
        raise ValueError("Invalid event at $.properties.amount: must be a finite number")


def validated_event_json(raw_event):
    """Return canonical JSON for a valid Bronze record, or None for an invalid one."""
    if raw_event is None:
        return None

    try:
        event = normalize_event_ids(json.loads(raw_event))
        validate_event(event)
        properties = event.get("properties", {})
        if isinstance(properties.get("duration"), float):
            # JSON Schema accepts 15.0 as an integer, while Spark expects an integer token.
            properties["duration"] = int(properties["duration"])
        return json.dumps(event, allow_nan=False)
    except (ValueError, RecursionError):
        return None
