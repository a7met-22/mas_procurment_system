"""Human review lifecycle with expiring, one-time review requests."""
from __future__ import annotations
import secrets
import threading
import time
from .config import SecurityConfig
from .contracts import ReviewStore, TelegramReviewAdapter
from .errors import PipelineError
from .models import ReviewDecision, ReviewRequest


class InMemoryReviewStore:
    """Development/test store only. Replace with transactional Redis/PostgreSQL in production."""
    def __init__(self) -> None:
        self._items: dict[str, ReviewRequest] = {}
        self._consumed: set[str] = set()
        self._lock = threading.Lock()

    def create(self, request: ReviewRequest) -> None:
        with self._lock:
            if request.review_id in self._items:
                raise PipelineError("REVIEW_ID_COLLISION", "human_review", "Review request already exists")
            self._items[request.review_id] = request

    def get(self, review_id: str) -> ReviewRequest | None:
        with self._lock:
            return self._items.get(review_id)

    def consume(self, review_id: str) -> bool:
        with self._lock:
            if review_id not in self._items or review_id in self._consumed:
                return False
            self._consumed.add(review_id)
            return True


class HumanReviewService:
    def __init__(self, config: SecurityConfig, store: ReviewStore,
                 telegram: TelegramReviewAdapter) -> None:
        self._config, self._store, self._telegram = config, store, telegram

    def request_review(self, sender_id: str, message_id: str | None, payload: dict) -> ReviewRequest:
        now = time.time()
        request = ReviewRequest(secrets.token_urlsafe(24), sender_id, message_id,
                                payload, now + self._config.review_ttl_seconds)
        self._store.create(request)
        # If sending fails, stored request expires; caller receives an integration error.
        try:
            self._telegram.send_review(request)
        except Exception as exc:
            raise PipelineError("REVIEW_DELIVERY_FAILED", "human_review", "Could not deliver review request") from exc
        return request

    def accept_decision(self, decision: ReviewDecision) -> ReviewRequest:
        request = self._store.get(decision.review_id)
        if request is None:
            raise PipelineError("REVIEW_NOT_FOUND", "human_review", "Review request was not found")
        if time.time() > request.expires_at:
            raise PipelineError("REVIEW_EXPIRED", "human_review", "Review request has expired")
        if not secrets.compare_digest(request.sender_id, decision.actor_id):
            raise PipelineError("REVIEW_ACTOR_MISMATCH", "human_review", "Actor is not authorized for this review")
        if decision.decision not in {"approve", "correct", "decline"}:
            raise PipelineError("INVALID_REVIEW_DECISION", "human_review", "Decision is not supported")
        if decision.decision != "correct" and decision.corrections:
            raise PipelineError("UNEXPECTED_CORRECTIONS", "human_review", "Corrections are only valid with the correct decision")
        if not self._store.consume(decision.review_id):
            raise PipelineError("REVIEW_ALREADY_CONSUMED", "human_review", "Review request was already processed")
        return request
