"""Ports/adapters contracts. Implement these using chosen OCR, STT, LLM and Telegram SDKs."""
from __future__ import annotations
from typing import Any, Protocol
from .models import ExtractionResult, IncomingMessage, ReviewDecision, ReviewRequest, SemanticResult


class Extractor(Protocol):
    def extract(self, message: IncomingMessage) -> ExtractionResult: ...


class SemanticAnalyzer(Protocol):
    def analyze(self, text: str) -> SemanticResult | dict[str, Any]: ...


class ReviewStore(Protocol):
    def create(self, request: ReviewRequest) -> None: ...
    def get(self, review_id: str) -> ReviewRequest | None: ...
    def consume(self, review_id: str) -> bool: ...


class TelegramReviewAdapter(Protocol):
    def send_review(self, request: ReviewRequest) -> None: ...


class DecisionHandler(Protocol):
    def handle(self, decision: ReviewDecision) -> None: ...
