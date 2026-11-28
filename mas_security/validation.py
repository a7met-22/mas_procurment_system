"""Deterministic validation for untrusted Telegram messages and file bytes."""
from __future__ import annotations
import re
from pathlib import PurePath
from .config import SecurityConfig
from .errors import PipelineError
from .models import IncomingMessage, InputKind

_MAGIC = {
    InputKind.PDF: ((b"%PDF-",),),
    InputKind.IMAGE: ((b"\x89PNG\r\n\x1a\n",), (b"\xff\xd8\xff",),
                      (b"GIF87a", b"GIF89a")),
    InputKind.AUDIO: ((b"OggS",), (b"ID3",), (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"),
                      (b"\x1aE\xdf\xa3",)),
}


def validate_message(message: IncomingMessage, config: SecurityConfig) -> None:
    if message.source not in config.allowed_sources:
        raise PipelineError("SOURCE_NOT_ALLOWED", "ingestion", "Message source is not allowed")
    if not message.sender_id or len(message.sender_id) > 128:
        raise PipelineError("INVALID_SENDER", "ingestion", "Sender identifier is invalid")
    if message.kind == InputKind.TEXT:
        if not isinstance(message.content, str):
            raise PipelineError("INVALID_TEXT_TYPE", "ingestion", "Text input must be a string")
        if not message.content.strip():
            raise PipelineError("EMPTY_INPUT", "ingestion", "Input is empty")
        if len(message.content) > config.max_text_chars:
            raise PipelineError("TEXT_TOO_LARGE", "ingestion", "Text input exceeds configured limit")
        return
    if not isinstance(message.content, bytes):
        raise PipelineError("INVALID_FILE_TYPE", "ingestion", "File content must be bytes")
    if not message.content:
        raise PipelineError("EMPTY_FILE", "ingestion", "Uploaded file is empty")
    if len(message.content) > config.max_file_bytes:
        raise PipelineError("FILE_TOO_LARGE", "ingestion", "Uploaded file exceeds configured limit")
    if message.filename and (len(message.filename) > config.max_filename_chars or
                             PurePath(message.filename).name != message.filename or
                             any(ord(c) < 32 for c in message.filename)):
        raise PipelineError("INVALID_FILENAME", "ingestion", "Filename is invalid")
    if not _has_expected_signature(message.kind, message.content):
        raise PipelineError("FILE_SIGNATURE_MISMATCH", "ingestion", "File signature does not match declared input kind")


def _has_expected_signature(kind: InputKind, data: bytes) -> bool:
    if kind == InputKind.IMAGE and len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return True
    if kind == InputKind.AUDIO and len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] == b"WAVE":
        return True
    groups = _MAGIC.get(kind, ())
    return any(any(data.startswith(signature) for signature in group) for group in groups)


_INVISIBLE = re.compile("[\\u0000-\\u0008\\u000b\\u000c\\u000e-\\u001f\\u007f\\ufeff]")


def normalize_text(text: str, max_chars: int) -> str:
    if not isinstance(text, str):
        raise PipelineError("INVALID_EXTRACTED_TEXT", "extracted_content_screening", "Extracted content must be text")
    cleaned = _INVISIBLE.sub("", text).strip()
    if not cleaned:
        raise PipelineError("EMPTY_EXTRACTED_TEXT", "extracted_content_screening", "No readable text was extracted")
    if len(cleaned) > max_chars:
        raise PipelineError("EXTRACTED_TEXT_TOO_LARGE", "extracted_content_screening", "Extracted text exceeds configured limit")
    return cleaned
