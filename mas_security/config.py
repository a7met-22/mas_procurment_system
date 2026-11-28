"""Central, explicit resource and policy limits. Tune these per deployment."""
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SecurityConfig:
    max_text_chars: int = 20_000
    max_file_bytes: int = 15 * 1024 * 1024
    max_extracted_chars: int = 100_000
    max_filename_chars: int = 180
    review_ttl_seconds: int = 15 * 60
    max_findings: int = 50
    min_semantic_confidence: float = 0.65
    allowed_sources: tuple[str, ...] = ("telegram",)
    allowed_projects: tuple[str, ...] = ()  # Empty means project names are not allowlisted yet.
    quarantine_on_suspicious_document_text: bool = False

    def __post_init__(self) -> None:
        positive = (self.max_text_chars, self.max_file_bytes, self.max_extracted_chars,
                    self.max_filename_chars, self.review_ttl_seconds, self.max_findings)
        if any(value <= 0 for value in positive):
            raise ValueError("Security limits must be positive")
        if not 0.0 <= self.min_semantic_confidence <= 1.0:
            raise ValueError("min_semantic_confidence must be between 0 and 1")
