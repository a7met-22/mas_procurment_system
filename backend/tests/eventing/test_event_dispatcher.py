from unittest.mock import AsyncMock

import pytest

from src.eventing.consumers.dispatcher import (
    EventDispatcher,
    HandlerNotFoundError,
)


@pytest.mark.asyncio
async def test_dispatch_calls_matching_handler():
    handler = AsyncMock()
    dispatcher = EventDispatcher(
        handlers={"order.created": handler}
    )
    envelope = {
        "event_type": "order.created",
        "event_id": "event-123",
    }

    await dispatcher.dispatch(envelope)

    handler.assert_awaited_once_with(envelope)


@pytest.mark.asyncio
async def test_dispatch_does_not_call_unrelated_handler():
    created_handler = AsyncMock()
    cancelled_handler = AsyncMock()

    dispatcher = EventDispatcher(
        handlers={
            "order.created": created_handler,
            "order.cancelled": cancelled_handler,
        }
    )

    await dispatcher.dispatch({"event_type": "order.created"})

    created_handler.assert_awaited_once()
    cancelled_handler.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_handler_raises_handler_not_found():
    dispatcher = EventDispatcher(handlers={})

    with pytest.raises(HandlerNotFoundError):
        await dispatcher.dispatch({"event_type": "order.created"})


@pytest.mark.parametrize(
    "event_type",
    [
        None,
        "",
        "   ",
        123,
        [],
    ],
)
@pytest.mark.asyncio
async def test_invalid_event_type_is_rejected(event_type):
    handler = AsyncMock()
    dispatcher = EventDispatcher(
        handlers={"order.created": handler}
    )

    with pytest.raises(ValueError):
        await dispatcher.dispatch({"event_type": event_type})

    handler.assert_not_awaited()


@pytest.mark.parametrize(
    "handlers",
    [
        {"": AsyncMock()},
        {"   ": AsyncMock()},
        {" order.created": AsyncMock()},
        {"order.created ": AsyncMock()},
        {1: AsyncMock()},
    ],
)
def test_invalid_handler_registration_is_rejected(handlers):
    with pytest.raises(ValueError):
        EventDispatcher(handlers=handlers)


def test_non_callable_handler_is_rejected():
    with pytest.raises(TypeError):
        EventDispatcher(
            handlers={"order.created": "not-a-callable"}
        )


def test_registered_event_types_are_exposed_as_tuple():
    dispatcher = EventDispatcher(
        handlers={
            "order.created": AsyncMock(),
            "order.cancelled": AsyncMock(),
        }
    )

    assert dispatcher.registered_event_types == (
        "order.created",
        "order.cancelled",
    )


def test_has_handler_checks_registration():
    dispatcher = EventDispatcher(
        handlers={"order.created": AsyncMock()}
    )

    assert dispatcher.has_handler("order.created") is True
    assert dispatcher.has_handler("order.cancelled") is False


@pytest.mark.asyncio
async def test_handler_exception_propagates_to_caller():
    handler = AsyncMock(
        side_effect=RuntimeError("handler failed")
    )
    dispatcher = EventDispatcher(
        handlers={"order.created": handler}
    )

    with pytest.raises(RuntimeError, match="handler failed"):
        await dispatcher.dispatch({"event_type": "order.created"})

    handler.assert_awaited_once()


def test_handler_registry_is_immutable_after_construction():
    original_handler = AsyncMock()
    dispatcher = EventDispatcher(
        handlers={"order.created": original_handler}
    )

    with pytest.raises(TypeError):
        dispatcher._handlers["order.cancelled"] = AsyncMock()
