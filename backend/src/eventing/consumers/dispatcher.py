from __future__ import annotations

from collections.abc import Awaitable, Callable
from types import MappingProxyType
from typing import Any


EventHandler = Callable[[dict[str, Any]], Awaitable[None]]


class HandlerNotFoundError(LookupError):
    """Raised when no handler is registered for an event type."""


class DuplicateHandlerError(ValueError):
    """Raised when an event type is registered more than once."""


class EventDispatcher:
    """
    Routes event envelopes to explicitly registered async handlers.

    The registry is immutable after construction.
    """

    def __init__(
        self,
        *,
        handlers: dict[str, EventHandler],
    ) -> None:
        registry: dict[str, EventHandler] = {}

        for event_type, handler in handlers.items():
            if not isinstance(event_type, str) or not event_type.strip():
                raise ValueError("event_type must be a non-empty string")

            if event_type != event_type.strip():
                raise ValueError(
                    "event_type must not contain surrounding whitespace"
                )

            if not callable(handler):
                raise TypeError(
                    f"Handler for {event_type!r} must be callable"
                )

            registry[event_type] = handler

        self._handlers = MappingProxyType(registry)

    async def dispatch(
        self,
        envelope: dict[str, Any],
    ) -> None:
        """
        Execute the registered handler for the event type.

        Handler exceptions propagate to the EventProcessor.
        """

        event_type = envelope.get("event_type")

        if not isinstance(event_type, str) or not event_type.strip():
            raise ValueError("Event envelope has an invalid event_type")

        handler = self._handlers.get(event_type)

        if handler is None:
            raise HandlerNotFoundError(
                f"No handler registered for event type: {event_type}"
            )

        await handler(envelope)

    def has_handler(
        self,
        event_type: str,
    ) -> bool:
        """Check whether an event type has a registered handler."""

        return event_type in self._handlers

    @property
    def registered_event_types(self) -> tuple[str, ...]:
        """Return the registered event types."""

        return tuple(self._handlers)