
from __future__ import annotations

import hashlib
import json
from typing import Any


class CanonicalSerializationError(ValueError):
    """Raised when a payload cannot be serialized as strict JSON."""


def canonical_json_dumps(payload: Any) -> str:
    try:
        return json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise CanonicalSerializationError(
            "Payload must contain strict JSON-compatible values only."
        ) from exc


def compute_canonical_hash(payload: Any) -> str:
    serialized = canonical_json_dumps(payload)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
