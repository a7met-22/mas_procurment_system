"""Six-stage MAS input pipeline. Semantic output remains advisory; approval is human-only."""
from __future__ import annotations
from .config import SecurityConfig
from .contracts import Extractor, SemanticAnalyzer
from .errors import PipelineError
from .extraction import BasicTextExtractor
from .models import Finding, IncomingMessage, InputKind, Outcome, PipelineResult, Stage
from .review import HumanReviewService
from .screening import screen_untrusted_text
from .semantic import validate_semantic_result
from .validation import normalize_text, validate_message


class MASInputPipeline:
    def __init__(self, config: SecurityConfig | None = None, extractor: Extractor | None = None,
                 semantic_analyzer: SemanticAnalyzer | None = None,
                 review_service: HumanReviewService | None = None) -> None:
        self.config = config or SecurityConfig()
        self.extractor = extractor or BasicTextExtractor()
        self.semantic_analyzer = semantic_analyzer
        self.review_service = review_service

    def process(self, message: IncomingMessage) -> PipelineResult:
        findings = []
        try:
            # 1. Ingestion: source, identity, type, byte/character and filename limits.
            validate_message(message, self.config)
            # 2. Input screening: text is screened now; binary payload is signature-checked at ingestion.
            if message.kind == InputKind.TEXT:
                findings.extend(screen_untrusted_text(message.content, self.config))
                if findings and self.config.quarantine_on_suspicious_document_text:
                    return PipelineResult(Outcome.QUARANTINED, Stage.INPUT_SCREENING,
                                          message.message_id, findings)
            # 3. OCR/STT/direct extraction.
            extraction = self.extractor.extract(message)
            # 4. Screen extracted content as untrusted data, without treating it as instructions.
            extracted_text = normalize_text(extraction.text, self.config.max_extracted_chars)
            extracted_findings = screen_untrusted_text(extracted_text, self.config)
            known = {(f.code, f.evidence) for f in findings}
            findings.extend(f for f in extracted_findings if (f.code, f.evidence) not in known)
            if findings and self.config.quarantine_on_suspicious_document_text:
                return PipelineResult(Outcome.QUARANTINED, Stage.EXTRACTED_CONTENT_SCREENING,
                                      message.message_id, findings, extraction=extraction)
            # 5. Semantic understanding is optional until a model adapter is configured.
            if self.semantic_analyzer is None:
                return PipelineResult(Outcome.NEEDS_REVIEW, Stage.SEMANTIC_ANALYSIS,
                                      message.message_id, findings, extraction=extraction,
                                      error_code="SEMANTIC_ANALYZER_NOT_CONFIGURED")
            semantic = validate_semantic_result(self.semantic_analyzer.analyze(extracted_text))
            if semantic.confidence < self.config.min_semantic_confidence:
                findings.append(Finding("LOW_SEMANTIC_CONFIDENCE", "medium",
                                        "Semantic confidence is below configured threshold"))
            if self.config.allowed_projects and any(p not in self.config.allowed_projects for p in semantic.project_candidates):
                findings.append(Finding("UNKNOWN_PROJECT_CANDIDATE", "medium",
                                        "Model returned a project outside the configured allowlist"))
            # 6. Telegram human review; no automatic approval path exists.
            if self.review_service is None:
                return PipelineResult(Outcome.NEEDS_REVIEW, Stage.HUMAN_REVIEW,
                                      message.message_id, findings, extraction, semantic,
                                      error_code="HUMAN_REVIEW_NOT_CONFIGURED")
            payload = {"document_type": semantic.document_type,
                       "project_candidates": semantic.project_candidates,
                       "summary": semantic.summary,
                       "extracted_fields": semantic.extracted_fields,
                       "confidence": semantic.confidence,
                       "uncertainties": semantic.uncertainties,
                       "findings": [f.code for f in findings]}
            review = self.review_service.request_review(message.sender_id, message.message_id, payload)
            return PipelineResult(Outcome.PENDING, Stage.HUMAN_REVIEW, message.message_id,
                                  findings, extraction, semantic, review.review_id)
        except PipelineError as exc:
            outcome = Outcome.REJECTED if exc.code not in {"INTEGRATION_NOT_CONFIGURED", "REVIEW_DELIVERY_FAILED"} else Outcome.NEEDS_REVIEW
            return PipelineResult(outcome, Stage(exc.stage) if exc.stage in {s.value for s in Stage} else Stage.INGESTION,
                                  message.message_id, findings, error_code=exc.code)
        except Exception:
            # Fail closed; do not leak exception text, file contents, prompts or credentials.
            return PipelineResult(Outcome.NEEDS_REVIEW, Stage.SEMANTIC_ANALYSIS,
                                  message.message_id, findings, error_code="UNEXPECTED_PIPELINE_ERROR")
