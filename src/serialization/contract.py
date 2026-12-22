"""Wire checks shared by newly captured events, archives and outbox recovery."""

import json
import re
from datetime import datetime
from pathlib import Path

from jsonschema import Draft202012Validator

MAX_BYTES = 256 * 1024
_schema = Path(__file__).resolve().parents[1] / "message-v1.schema.json"
if not _schema.is_file():  # Source checkout
    _schema = Path(__file__).resolve().parents[3] / "contracts" / _schema.name
_validator = Draft202012Validator(json.loads(_schema.read_bytes()))

# Reject the whole event. Never silently edit the source or echo the failing value.
_unsafe = re.compile(
    r"authorization\s*:|\b(?:bearer|bot)\s+[\w.-]{20,}|"
    r"(?:token|password|api[_-]?key|secret)\s*[\"']?\s*[:=]\s*\S|"
    r"\b[a-z]{2,12}://[^/:\s]+:[^/\s]+@|"
    r"(?:cdn\.discordapp\.com|media\.discordapp\.net)/(?:ephemeral-)?attachments/|"
    r"discord(?:app)?\.com/api/(?:v\d+/)?webhooks/|"
    r"\b[\w-]{23,28}\.[\w-]{6}\.[\w-]{25,}\b",
    re.IGNORECASE,
)


class InvalidEvent(ValueError):
    """Intentionally contains no payload, provider or validation details."""


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise InvalidEvent("duplicate key")
    return result


def _reject_number(_):
    raise InvalidEvent("unsupported number")


def _check_strings(value, secrets, key=""):
    if isinstance(value, dict):
        for name, item in value.items():
            _check_strings(item, secrets, name)
    elif isinstance(value, list):
        for item in value:
            _check_strings(item, secrets, key)
    elif isinstance(value, str):
        # Python's regex $ also accepts a final newline. IDs must match in full.
        if (key in {"source", "id"} or key.endswith(("_id", "_ids"))) and value.endswith("\n"):
            raise InvalidEvent("invalid identifier")
        value.encode("utf-8")  # Reject unpaired surrogates, including JSON escapes.
        if _unsafe.search(value) or any(secret and secret in value for secret in secrets):
            raise InvalidEvent("unsafe event withheld")


def validate(payload: bytes, secrets: tuple[str, ...] = ()) -> dict:
    if not isinstance(payload, bytes) or len(payload) > MAX_BYTES:
        raise InvalidEvent("expected at most 256 KiB of bytes")
    try:
        event = json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=_unique,
            parse_constant=_reject_number,
            parse_float=_reject_number,
        )
        if not _validator.is_valid(event):
            raise InvalidEvent("schema violation")
        _check_strings(event, secrets)
        for key in ("ingested_at", "created_at", "edited_at", "deleted_at"):
            if event.get(key) is not None:
                datetime.fromisoformat(event[key])
        for embed in event.get("embeds", []):
            if embed.get("timestamp") is not None:
                datetime.fromisoformat(embed["timestamp"])
        if "edited_at" in event and datetime.fromisoformat(
            event["edited_at"]
        ) < datetime.fromisoformat(event["created_at"]):
            raise InvalidEvent("edit before creation")
        return event
    except InvalidEvent:
        raise
    except (ValueError, OverflowError, RecursionError, TypeError):
        raise InvalidEvent("malformed event") from None


def encode(event: dict) -> bytes:
    try:
        payload = json.dumps(
            event, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode()
    except (TypeError, ValueError, RecursionError):
        raise InvalidEvent("cannot encode event") from None
    validate(payload)
    return payload
