"""Non-destructive suspicious-content screening; findings are not proof of maliciousness."""
from __future__ import annotations
import re
from .config import SecurityConfig
from .models import Finding

_PATTERNS = (
    ("PROMPT_OVERRIDE", "high", re.compile(r"(?i)\b(ignore|disregard|override)\s+(all\s+)?(previous|prior|system)\s+instructions\b")),
    ("PROMPT_OVERRIDE_AR", "high", re.compile(r"تجاهل\s+(كل\s+)?(التعليمات|الأوامر)\s+(السابقة|أعلاه)")),
    ("ROLE_IMPERSONATION", "medium", re.compile(r"(?i)\b(system prompt|developer message|assistant instructions)\b")),
    ("CODE_EXECUTION_TEXT", "medium", re.compile(r"(?i)\b(eval\s*\(|exec\s*\(|__import__\s*\()")),
)


def screen_untrusted_text(text: str, config: SecurityConfig) -> list[Finding]:
    findings: list[Finding] = []
    for code, severity, pattern in _PATTERNS:
        match = pattern.search(text)
        if match:
            findings.append(Finding(code, severity,
                "Potential instruction-like or executable content found in untrusted text",
                evidence=match.group(0)[:120]))
            if len(findings) >= config.max_findings:
                break
    return findings
