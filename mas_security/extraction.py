from __future__ import annotations
from .contracts import Extractor
from .errors import IntegrationNotConfigured
from .models import ExtractionResult, IncomingMessage, InputKind


class BasicTextExtractor:
    """Built-in text path. Binary formats require an explicitly configured OCR/STT adapter."""
    def extract(self, message: IncomingMessage) -> ExtractionResult:
        if message.kind == InputKind.TEXT and isinstance(message.content, str):
            return ExtractionResult(text=message.content, method="direct_text")
        raise IntegrationNotConfigured(f"extractor:{message.kind.value}")
