"""Safe result serialization: never include raw input, OCR text or model prompt."""
from dataclasses import asdict
from enum import Enum
from typing import Any
from .models import PipelineResult


def to_public_dict(result: PipelineResult) -> dict[str, Any]:
    def safe(value: Any) -> Any:
        if isinstance(value, Enum): return value.value
        if isinstance(value, list): return [safe(v) for v in value]
        if isinstance(value, dict): return {str(k): safe(v) for k, v in value.items()}
        return value
    data = asdict(result)
    # Extraction text and semantic extracted values can contain sensitive business data.
    if data.get("extraction") is not None:
        data["extraction"] = {"method": data["extraction"]["method"],
                              "metadata": data["extraction"]["metadata"], "text_included": False}
    return safe(data)
