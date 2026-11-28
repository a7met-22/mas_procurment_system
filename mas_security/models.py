"""Typed domain models for the MAS input-security pipeline."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class InputKind(str, Enum):
    TEXT = "text"
    IMAGE = "image"
    PDF = "pdf"
    AUDIO = "audio"


class Stage(str, Enum):
    INGESTION = "ingestion"
    INPUT_SCREENING = "input_screening"
    EXTRACTION = "extraction"
    EXTRACTED_CONTENT_SCREENING = "extracted_content_screening"
    SEMANTIC_ANALYSIS = "semantic_analysis"
    HUMAN_REVIEW = "human_review"


class Outcome(str, Enum):
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    QUARANTINED = "quarantined"
    NEEDS_REVIEW = "needs_review"
    PENDING = "pending"
    APPROVED = "approved"
    CORRECTED = "corrected"
    DECLINED = "declined"


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    source: str
    sender_id: str
    kind: InputKind
    content: str | bytes
    filename: str | None = None
    declared_mime_type: str | None = None
    message_id: str | None = None
    received_at: str | None = None


@dataclass(frozen=True, slots=True)
class Finding:
    code: str
    severity: str
    message: str
    evidence: str | None = None


@dataclass(slots=True)
class ExtractionResult:
    text: str
    method: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class SemanticResult:
    document_type: str
    project_candidates: list[str]
    summary: str
    extracted_fields: dict[str, Any]
    confidence: float
    uncertainties: list[str] = field(default_factory=list)


@dataclass(slots=True)
class PipelineResult:
    outcome: Outcome
    stage: Stage
    message_id: str | None
    findings: list[Finding] = field(default_factory=list)
    extraction: ExtractionResult | None = None
    semantic: SemanticResult | None = None
    review_id: str | None = None
    error_code: str | None = None


@dataclass(frozen=True, slots=True)
class ReviewRequest:
    review_id: str
    sender_id: str
    message_id: str | None
    payload: dict[str, Any]
    expires_at: float


@dataclass(frozen=True, slots=True)
class ReviewDecision:
    review_id: str
    actor_id: str
    decision: str  # approve | correct | decline
    corrections: dict[str, Any] = field(default_factory=dict)
