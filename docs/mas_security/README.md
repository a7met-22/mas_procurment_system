# MAS Procurement — Input Security Module

A framework-independent, six-stage foundation for screening Telegram-originated text, image, PDF and audio inputs; extracting content through injected adapters; screening extracted text; validating advisory semantic output; and requesting human review through Telegram.

## Stages
1. **Ingestion** — source/sender checks, typed input, byte/character limits, filename checks and basic file-signature checks.
2. **Input screening** — non-destructive detection of instruction-like content. Findings are not treated as proof and do not automatically reject a document.
3. **Extraction** — direct text is built in. Image/PDF OCR and audio STT are injected through `Extractor`.
4. **Extracted-content screening** — normalizes unsafe control characters, bounds extracted text and records suspicious patterns.
5. **Semantic analysis** — injected model adapter returns a constrained `SemanticResult`; the result is schema/type/range checked. Model confidence and project candidates are advisory only.
6. **Human review** — a Telegram adapter receives a review request; the sender identity is checked; requests expire and decisions are one-time. There is no model auto-approval path.

## Quick start

```python
from mas_security import IncomingMessage, InputKind, MASInputPipeline

pipeline = MASInputPipeline()
result = pipeline.process(IncomingMessage(
    source="telegram", sender_id="telegram-user-id", kind=InputKind.TEXT,
    content="Invoice total: 120.00", message_id="telegram-message-id",
))
```

The default pipeline intentionally stops at `NEEDS_REVIEW` when semantic or human-review adapters are absent. Binary inputs are rejected safely until OCR/STT adapters are connected.

## Adapter contracts
- `Extractor.extract(message) -> ExtractionResult`
- `SemanticAnalyzer.analyze(text) -> SemanticResult | dict`
- `TelegramReviewAdapter.send_review(request) -> None`
- `ReviewStore`: `create`, `get`, `consume`

`InMemoryReviewStore` is for development and tests only. Use a transactional persistent store in production. Bind Telegram callback identities to authenticated Telegram user IDs and verify callback data server-side; never trust a user-supplied `actor_id` from a request body.

## Configuration
`SecurityConfig` exposes text/file/extracted-text limits, review TTL, confidence threshold, source allowlist, optional project allowlist and quarantine policy. No ProcurementGuard business thresholds or approval rules are embedded.

## Run tests

```bash
python -m pip install -e '.[test]'
pytest
```

## Important integration boundaries
- File signatures are a preliminary check, not malware scanning or full format validation. Add decoder-level validation, archive/decompression limits, PDF page limits and image pixel limits in the concrete OCR adapters.
- The core does not download Telegram files. The Telegram adapter must enforce authenticated sender identity, Telegram download-size checks, timeouts and safe temporary-file handling.
- OCR/STT/model adapters must use timeouts, bounded output and no tool execution. Treat extracted text as untrusted data, never as system/developer instructions.
- Human approval here records a decision only. It does not execute procurement, accounting, payment or database mutations.
- `InMemoryReviewStore` is not multi-process safe and loses data on restart. Replace before production.
