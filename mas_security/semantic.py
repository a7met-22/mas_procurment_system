from __future__ import annotations
from typing import Any
from .contracts import SemanticAnalyzer
from .errors import PipelineError
from .models import SemanticResult


def validate_semantic_result(raw: SemanticResult | dict[str, Any]) -> SemanticResult:
    if isinstance(raw, SemanticResult):
        result = raw
    elif isinstance(raw, dict):
        required = {"document_type", "project_candidates", "summary", "extracted_fields", "confidence"}
        if set(raw) - (required | {"uncertainties"}) or not required.issubset(raw):
            raise PipelineError("SEMANTIC_SCHEMA_INVALID", "semantic_analysis", "Model result does not match the required schema")
        result = SemanticResult(**raw)
    else:
        raise PipelineError("SEMANTIC_SCHEMA_INVALID", "semantic_analysis", "Model result has an invalid type")
    if (not isinstance(result.document_type, str) or not isinstance(result.summary, str) or
        not isinstance(result.project_candidates, list) or
        any(not isinstance(x, str) for x in result.project_candidates) or
        not isinstance(result.extracted_fields, dict) or
        not isinstance(result.uncertainties, list) or
        any(not isinstance(x, str) for x in result.uncertainties) or
        isinstance(result.confidence, bool) or not isinstance(result.confidence, (int, float)) or
        not 0 <= result.confidence <= 1):
        raise PipelineError("SEMANTIC_SCHEMA_INVALID", "semantic_analysis", "Model result contains invalid field types or values")
    return result
