


from __future__ import annotations

import re
from typing import Any, Dict, Optional, Set
from uuid import UUID, uuid4

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.blackboard import (
    ALLOWED_AGENT_SLOTS,
    AgentSlotTxResult,
    BlackboardAccessDeniedError,
    BlackboardError,
    BlackboardSerializationError,
    BoardType,
    IdempotencyPayloadConflictError,
    OrderProjectionSnapshot,
    OrderUpdateTxResult,
    SlotSnapshotItem,
    StaleOrderRevisionError,
)
from src.core.logger import get_logger
from src.core.serialization import (
    CanonicalSerializationError,
    compute_canonical_hash,
)
from src.database.models import (
    OrderAgentSlotModel,
    OrderModel,
    OutboxEventModel,
    ProcessedIdempotencyRecordModel,
)


logger = get_logger("blackboard_repository")

_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

_IDEMPOTENCY_PK_CONSTRAINT = "processed_idempotency_records_pkey"
_CURRENT_SCHEMA_VERSION = 1
_CURRENT_OUTBOX_EVENT_SCHEMA_VERSION = 1

ALLOWED_ORDER_COLUMNS = frozenset({
    "project_reference_code",
    "raw_text",
    "status",
    "order_payload",
})

ALLOWED_ORDER_PAYLOAD_MERGE_KEYS = frozenset({
    "items",
    "delivery_location",
    "urgency_level",
    "notes",
    "attachments",
    "estimated_budget",
})

ALLOWED_ORCHESTRATOR_META_KEYS = frozenset({
    "routing_decision",
    "parsed_intent",
    "active_leaders",
    "last_user_modification_reason",
    "hold_reason",
    "status",
    "project_reference_code",
})


class PostgresBlackboardRepository:
    """
    PostgreSQL implementation of BlackboardRepositoryProtocol.

    PostgreSQL is the durable source of truth.
    Each write transaction commits business data, idempotency and Outbox
    together. Redis projection is handled by BlackboardManager/OutboxRelay.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        lock_timeout_ms: int = 5000,
        statement_timeout_ms: int = 10000,
    ) -> None:
        self._require_strict_int(
            lock_timeout_ms,
            "lock_timeout_ms",
            min_val=100,
            max_val=60000,
        )
        self._require_strict_int(
            statement_timeout_ms,
            "statement_timeout_ms",
            min_val=500,
            max_val=120000,
        )

        self._session_factory = session_factory
        self._lock_timeout_ms = lock_timeout_ms
        self._statement_timeout_ms = statement_timeout_ms

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def _require_strict_int(
        value: Any,
        field_name: str,
        *,
        min_val: int = 0,
        max_val: Optional[int] = None,
    ) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise BlackboardError(
                f"Field '{field_name}' must be an integer."
            )

        if value < min_val:
            raise BlackboardError(
                f"Field '{field_name}' must be >= {min_val}."
            )

        if max_val is not None and value > max_val:
            raise BlackboardError(
                f"Field '{field_name}' must be <= {max_val}."
            )

        return value

    @staticmethod
    def _require_non_empty_str(
        value: Any,
        field_name: str,
        *,
        max_len: int = 128,
    ) -> str:
        if (
            not isinstance(value, str)
            or not value.strip()
            or len(value) > max_len
        ):
            raise BlackboardError(
                f"Field '{field_name}' must be a non-empty string "
                f"with at most {max_len} characters."
            )

        return value

    @staticmethod
    def _require_sha256_hex(value: Any, field_name: str) -> str:
        if (
            not isinstance(value, str)
            or _SHA256_HEX_RE.fullmatch(value) is None
        ):
            raise BlackboardError(
                f"Field '{field_name}' must be a lowercase SHA-256 hex string."
            )

        return value

    @staticmethod
    def _require_str_key_dict(
        value: Any,
        field_name: str,
    ) -> Dict[str, Any]:
        if not isinstance(value, dict):
            raise BlackboardSerializationError(
                f"Field '{field_name}' must be a dictionary."
            )

        if any(not isinstance(key, str) for key in value):
            raise BlackboardSerializationError(
                f"All keys in '{field_name}' must be strings."
            )

        return value

    @staticmethod
    def _parse_board_type(value: Any) -> BoardType:
        if isinstance(value, BoardType):
            return value

        if isinstance(value, str):
            try:
                return BoardType(value)
            except ValueError as exc:
                raise BlackboardError(
                    f"Invalid board_type: '{value}'."
                ) from exc

        raise BlackboardError("Invalid board_type type.")

    @staticmethod
    def _validate_uuid(value: Any, field_name: str) -> str:
        if not isinstance(value, str):
            raise BlackboardSerializationError(
                f"'{field_name}' must be a UUID string."
            )

        try:
            parsed = UUID(value)
        except (ValueError, TypeError, AttributeError) as exc:
            raise BlackboardSerializationError(
                f"'{field_name}' contains an invalid UUID."
            ) from exc

        return str(parsed)

    @staticmethod
    def _validate_payload_hash(
        payload: Dict[str, Any],
        supplied_hash: str,
    ) -> None:
        try:
            actual_hash = compute_canonical_hash(payload)
        except CanonicalSerializationError as exc:
            raise BlackboardSerializationError(str(exc)) from exc

        if actual_hash != supplied_hash:
            raise IdempotencyPayloadConflictError(
                "Provided payload_hash does not match the supplied payload."
            )

    @staticmethod
    def _extract_pg_constraint_name(
        exc: BaseException,
    ) -> Optional[str]:
        visited: Set[int] = set()
        current: Optional[BaseException] = exc

        while current is not None and id(current) not in visited:
            visited.add(id(current))

            diag = getattr(current, "diag", None)
            if diag is not None:
                name = getattr(diag, "constraint_name", None)
                if isinstance(name, str) and name:
                    return name

            name = getattr(current, "constraint_name", None)
            if isinstance(name, str) and name:
                return name

            current = (
                getattr(current, "__cause__", None)
                or getattr(current, "orig", None)
                or getattr(current, "__context__", None)
            )

        return None

    async def _apply_tx_timeouts(
        self,
        session: AsyncSession,
    ) -> None:
        await session.execute(
            text("SELECT set_config('lock_timeout', :value, true)"),
            {"value": f"{self._lock_timeout_ms}ms"},
        )

        await session.execute(
            text("SELECT set_config('statement_timeout', :value, true)"),
            {"value": f"{self._statement_timeout_ms}ms"},
        )

    # ------------------------------------------------------------------
    # Idempotency lookup and replay
    # ------------------------------------------------------------------

    async def _fetch_idempotency_in_fresh_session(
        self,
        idempotency_key: str,
    ) -> Optional[ProcessedIdempotencyRecordModel]:
        async with self._session_factory() as session:
            result = await session.execute(
                select(ProcessedIdempotencyRecordModel).where(
                    ProcessedIdempotencyRecordModel.idempotency_key
                    == idempotency_key
                )
            )

            return result.scalar_one_or_none()

    def _validate_idempotency_record(
        self,
        record: ProcessedIdempotencyRecordModel,
        *,
        expected_order_id: str,
        expected_operation_type: str,
        expected_hash: str,
    ) -> Dict[str, Any]:
        if (
            record.order_id != expected_order_id
            or record.operation_type != expected_operation_type
            or record.payload_hash != expected_hash
        ):
            raise IdempotencyPayloadConflictError(
                "Idempotency key was already used with a different operation "
                "or payload."
            )

        schema_version = self._require_strict_int(
            record.schema_version,
            "schema_version",
            min_val=1,
        )

        if schema_version != _CURRENT_SCHEMA_VERSION:
            raise BlackboardError(
                f"Unsupported idempotency schema_version: {schema_version}."
            )

        return self._require_str_key_dict(
            record.result_snapshot,
            "result_snapshot",
        )

    def _deserialize_order_update_snapshot(
        self,
        record: ProcessedIdempotencyRecordModel,
        expected_order_id: str,
        expected_hash: str,
    ) -> OrderUpdateTxResult:
        snapshot = self._validate_idempotency_record(
            record,
            expected_order_id=expected_order_id,
            expected_operation_type="ORDER_UPDATE",
            expected_hash=expected_hash,
        )

        if snapshot.get("order_id") != expected_order_id:
            raise BlackboardSerializationError(
                "Idempotency snapshot order_id mismatch."
            )

        new_revision = self._require_strict_int(
            snapshot.get("new_order_revision"),
            "new_order_revision",
            min_val=1,
        )
        aggregate_sequence = self._require_strict_int(
            snapshot.get("aggregate_sequence"),
            "aggregate_sequence",
            min_val=1,
        )
        event_id = self._validate_uuid(
            snapshot.get("outbox_event_id"),
            "outbox_event_id",
        )

        return OrderUpdateTxResult(
            order_id=expected_order_id,
            new_order_revision=new_revision,
            aggregate_sequence=aggregate_sequence,
            outbox_event_id=event_id,
            replayed=True,
        )

    def _deserialize_agent_slot_snapshot(
        self,
        record: ProcessedIdempotencyRecordModel,
        expected_order_id: str,
        expected_hash: str,
        expected_board_type: BoardType,
        expected_slot_name: str,
    ) -> AgentSlotTxResult:
        snapshot = self._validate_idempotency_record(
            record,
            expected_order_id=expected_order_id,
            expected_operation_type="AGENT_SLOT_COMMIT",
            expected_hash=expected_hash,
        )

        if snapshot.get("order_id") != expected_order_id:
            raise BlackboardSerializationError(
                "Idempotency snapshot order_id mismatch."
            )

        board_type = self._parse_board_type(snapshot.get("board_type"))
        slot_name = self._require_non_empty_str(
            snapshot.get("slot_name"),
            "slot_name",
            max_len=64,
        )

        if (
            board_type != expected_board_type
            or slot_name != expected_slot_name
        ):
            raise BlackboardSerializationError(
                "Idempotency snapshot does not match the requested slot."
            )

        slot_revision = self._require_strict_int(
            snapshot.get("new_slot_revision"),
            "new_slot_revision",
            min_val=1,
        )
        order_revision = self._require_strict_int(
            snapshot.get("at_order_revision"),
            "at_order_revision",
            min_val=1,
        )
        aggregate_sequence = self._require_strict_int(
            snapshot.get("aggregate_sequence"),
            "aggregate_sequence",
            min_val=1,
        )
        event_id = self._validate_uuid(
            snapshot.get("outbox_event_id"),
            "outbox_event_id",
        )

        return AgentSlotTxResult(
            order_id=expected_order_id,
            board_type=board_type,
            slot_name=slot_name,
            new_slot_revision=slot_revision,
            at_order_revision=order_revision,
            aggregate_sequence=aggregate_sequence,
            outbox_event_id=event_id,
            replayed=True,
        )

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    async def fetch_durable_order_revision(
        self,
        order_id: str,
    ) -> int:
        self._require_non_empty_str(order_id, "order_id")

        async with self._session_factory() as session:
            await self._apply_tx_timeouts(session)

            result = await session.execute(
                select(OrderModel.order_revision).where(
                    OrderModel.order_id == order_id
                )
            )

            revision = result.scalar_one_or_none()

            if revision is None:
                raise BlackboardError(
                    f"Order '{order_id}' not found in PostgreSQL."
                )

            return self._require_strict_int(
                revision,
                "order_revision",
                min_val=1,
            )

    async def fetch_order_projection_snapshot(
        self,
        order_id: str,
    ) -> OrderProjectionSnapshot:
        self._require_non_empty_str(order_id, "order_id")

        async with self._session_factory() as session:
            try:
                # Must be configured before the first SQL statement.
                await session.connection(
                    execution_options={
                        "isolation_level": "REPEATABLE READ"
                    }
                )

                # This is the first SQL statement in this transaction.
                await session.execute(
                    text("SET TRANSACTION READ ONLY")
                )

                await self._apply_tx_timeouts(session)

                order_result = await session.execute(
                    select(
                        OrderModel.order_revision,
                        OrderModel.orchestrator_meta,
                    ).where(OrderModel.order_id == order_id)
                )

                order_row = order_result.one_or_none()

                if order_row is None:
                    raise BlackboardError(
                        f"Order '{order_id}' not found for snapshot rebuild."
                    )

                order_revision = self._require_strict_int(
                    order_row.order_revision,
                    "order_revision",
                    min_val=1,
                )

                orchestrator_meta = self._require_str_key_dict(
                    order_row.orchestrator_meta,
                    "orchestrator_meta",
                )

                slot_result = await session.execute(
                    select(OrderAgentSlotModel).where(
                        OrderAgentSlotModel.order_id == order_id
                    )
                )

                slot_rows = slot_result.scalars().all()
                snapshot_items = []

                for row in slot_rows:
                    board_type = self._parse_board_type(row.board_type)

                    slot_name = self._require_non_empty_str(
                        row.slot_name,
                        "slot_name",
                        max_len=64,
                    )

                    slot_payload = self._require_str_key_dict(
                        row.slot_payload,
                        "slot_payload",
                    )

                    slot_revision = self._require_strict_int(
                        row.slot_revision,
                        "slot_revision",
                        min_val=1,
                    )

                    produced_revision = self._require_strict_int(
                        row.produced_at_order_revision,
                        "produced_at_order_revision",
                        min_val=1,
                    )

                    if produced_revision > order_revision:
                        raise BlackboardSerializationError(
                            "Slot was produced at a future order revision."
                        )

                    snapshot_items.append(
                        SlotSnapshotItem(
                            board_type=board_type,
                            slot_name=slot_name,
                            slot_payload=dict(slot_payload),
                            slot_revision=slot_revision,
                            produced_at_order_revision=produced_revision,
                        )
                    )

                await session.commit()

                return OrderProjectionSnapshot(
                    order_id=order_id,
                    order_revision=order_revision,
                    orchestrator_meta=dict(orchestrator_meta),
                    slots=tuple(snapshot_items),
                )

            except BaseException:
                await session.rollback()
                raise

    # ------------------------------------------------------------------
    # Durable order update
    # ------------------------------------------------------------------

    async def commit_order_update_tx(
        self,
        order_id: str,
        order_updates: Dict[str, Any],
        orchestrator_meta_updates: Dict[str, Any],
        idempotency_key: str,
        payload_hash: str,
    ) -> OrderUpdateTxResult:
        self._require_non_empty_str(order_id, "order_id")
        self._require_sha256_hex(idempotency_key, "idempotency_key")
        self._require_sha256_hex(payload_hash, "payload_hash")

        clean_updates = self._require_str_key_dict(
            order_updates,
            "order_updates",
        )
        clean_meta_updates = self._require_str_key_dict(
            orchestrator_meta_updates,
            "orchestrator_meta_updates",
        )

        unknown_columns = set(clean_updates) - ALLOWED_ORDER_COLUMNS
        if unknown_columns:
            raise BlackboardAccessDeniedError(
                f"Disallowed order update fields: {sorted(unknown_columns)}"
            )

        unknown_meta = set(clean_meta_updates) - ALLOWED_ORCHESTRATOR_META_KEYS
        if unknown_meta:
            raise BlackboardAccessDeniedError(
                f"Disallowed orchestrator metadata fields: {sorted(unknown_meta)}"
            )

        payload_patch: Dict[str, Any] = {}

        if "order_payload" in clean_updates:
            payload_patch = self._require_str_key_dict(
                clean_updates["order_payload"],
                "order_payload",
            )

            unknown_payload_keys = (
                set(payload_patch) - ALLOWED_ORDER_PAYLOAD_MERGE_KEYS
            )

            if unknown_payload_keys:
                raise BlackboardAccessDeniedError(
                    "Disallowed order_payload keys: "
                    f"{sorted(unknown_payload_keys)}"
                )

        self._validate_payload_hash(
            {
                "order_updates": clean_updates,
                "orchestrator_meta_updates": clean_meta_updates,
            },
            payload_hash,
        )

        try:
            async with self._session_factory() as session:
                async with session.begin():
                    await self._apply_tx_timeouts(session)

                    # Serialize all writes for this order.
                    order_result = await session.execute(
                        select(OrderModel)
                        .where(OrderModel.order_id == order_id)
                        .with_for_update()
                    )

                    order = order_result.scalar_one_or_none()

                    if order is None:
                        raise BlackboardError(
                            f"Order '{order_id}' does not exist."
                        )

                    # Idempotency lookup occurs before any mutation.
                    idem_result = await session.execute(
                        select(ProcessedIdempotencyRecordModel).where(
                            ProcessedIdempotencyRecordModel.idempotency_key
                            == idempotency_key
                        )
                    )

                    existing = idem_result.scalar_one_or_none()

                    if existing is not None:
                        return self._deserialize_order_update_snapshot(
                            existing,
                            order_id,
                            payload_hash,
                        )

                    current_revision = self._require_strict_int(
                        order.order_revision,
                        "order_revision",
                        min_val=1,
                    )
                    current_sequence = self._require_strict_int(
                        order.last_aggregate_sequence,
                        "last_aggregate_sequence",
                        min_val=0,
                    )

                    current_payload = self._require_str_key_dict(
                        order.order_payload,
                        "order_payload",
                    )
                    current_meta = self._require_str_key_dict(
                        order.orchestrator_meta,
                        "orchestrator_meta",
                    )

                    for column, value in clean_updates.items():
                        if column == "order_payload":
                            merged_payload = dict(current_payload)
                            merged_payload.update(payload_patch)
                            order.order_payload = merged_payload
                        else:
                            setattr(order, column, value)

                    merged_meta = dict(current_meta)
                    merged_meta.update(clean_meta_updates)
                    order.orchestrator_meta = merged_meta

                    new_revision = current_revision + 1
                    next_sequence = current_sequence + 1

                    order.order_revision = new_revision
                    order.last_aggregate_sequence = next_sequence
                    order.updated_at = func.now()

                    event_uuid = uuid4()
                    event_id = str(event_uuid)

                    session.add(
                        OutboxEventModel(
                            event_id=event_uuid,
                            order_id=order_id,
                            aggregate_sequence=next_sequence,
                            order_revision=new_revision,
                            slot_revision=None,
                            event_type="ORDER_UPDATED",
                            schema_version=_CURRENT_OUTBOX_EVENT_SCHEMA_VERSION,
                            payload={
                                "order_id": order_id,
                                "order_revision": new_revision,
                                "aggregate_sequence": next_sequence,
                                "order_updates": clean_updates,
                                "orchestrator_meta_updates": clean_meta_updates,
                            },
                            status="PENDING",
                            attempt_count=0,
                            available_at=func.now(),
                        )
                    )

                    result_snapshot = {
                        "order_id": order_id,
                        "new_order_revision": new_revision,
                        "aggregate_sequence": next_sequence,
                        "outbox_event_id": event_id,
                    }

                    session.add(
                        ProcessedIdempotencyRecordModel(
                            idempotency_key=idempotency_key,
                            order_id=order_id,
                            operation_type="ORDER_UPDATE",
                            payload_hash=payload_hash,
                            schema_version=_CURRENT_SCHEMA_VERSION,
                            result_snapshot=result_snapshot,
                        )
                    )

                    return OrderUpdateTxResult(
                        order_id=order_id,
                        new_order_revision=new_revision,
                        aggregate_sequence=next_sequence,
                        outbox_event_id=event_id,
                        replayed=False,
                    )

        except IntegrityError as exc:
            # The transaction context has rolled back before this handler.
            constraint = self._extract_pg_constraint_name(exc)

            if constraint != _IDEMPOTENCY_PK_CONSTRAINT:
                raise

            existing = await self._fetch_idempotency_in_fresh_session(
                idempotency_key
            )

            if existing is None:
                raise

            return self._deserialize_order_update_snapshot(
                existing,
                order_id,
                payload_hash,
            )

    # ------------------------------------------------------------------
    # Durable agent slot commit
    # ------------------------------------------------------------------

    async def commit_agent_slot_tx(
        self,
        order_id: str,
        board_type: BoardType,
        agent_name: str,
        slot_name: str,
        slot_payload: Dict[str, Any],
        expected_order_revision: int,
        idempotency_key: str,
        payload_hash: str,
    ) -> AgentSlotTxResult:
        self._require_non_empty_str(order_id, "order_id")
        self._require_non_empty_str(
            agent_name,
            "agent_name",
            max_len=64,
        )
        self._require_non_empty_str(
            slot_name,
            "slot_name",
            max_len=64,
        )

        parsed_board = self._parse_board_type(board_type)

        clean_slot_payload = self._require_str_key_dict(
            slot_payload,
            "slot_payload",
        )

        self._require_strict_int(
            expected_order_revision,
            "expected_order_revision",
            min_val=1,
        )
        self._require_sha256_hex(idempotency_key, "idempotency_key")
        self._require_sha256_hex(payload_hash, "payload_hash")

        allowed_slots = (
            ALLOWED_AGENT_SLOTS
            .get(parsed_board, {})
            .get(agent_name, frozenset())
        )

        if slot_name not in allowed_slots:
            raise BlackboardAccessDeniedError(
                f"Agent '{agent_name}' cannot write slot '{slot_name}' "
                f"on board '{parsed_board.value}'."
            )

        self._validate_payload_hash(
            {
                "board_type": parsed_board.value,
                "agent_name": agent_name,
                "slot_name": slot_name,
                "expected_order_revision": expected_order_revision,
                "slot_payload": clean_slot_payload,
            },
            payload_hash,
        )

        try:
            async with self._session_factory() as session:
                async with session.begin():
                    await self._apply_tx_timeouts(session)

                    # Lock parent order before checking revisions or writing.
                    order_result = await session.execute(
                        select(OrderModel)
                        .where(OrderModel.order_id == order_id)
                        .with_for_update()
                    )

                    order = order_result.scalar_one_or_none()

                    if order is None:
                        raise BlackboardError(
                            f"Order '{order_id}' does not exist."
                        )

                    # Replay must happen before stale-revision validation.
                    idem_result = await session.execute(
                        select(ProcessedIdempotencyRecordModel).where(
                            ProcessedIdempotencyRecordModel.idempotency_key
                            == idempotency_key
                        )
                    )

                    existing = idem_result.scalar_one_or_none()

                    if existing is not None:
                        return self._deserialize_agent_slot_snapshot(
                            existing,
                            order_id,
                            payload_hash,
                            parsed_board,
                            slot_name,
                        )

                    current_revision = self._require_strict_int(
                        order.order_revision,
                        "order_revision",
                        min_val=1,
                    )

                    if current_revision != expected_order_revision:
                        raise StaleOrderRevisionError(
                            f"Expected order revision {expected_order_revision}, "
                            f"but database is at {current_revision}."
                        )

                    current_sequence = self._require_strict_int(
                        order.last_aggregate_sequence,
                        "last_aggregate_sequence",
                        min_val=0,
                    )

                    upsert_stmt = (
                        pg_insert(OrderAgentSlotModel)
                        .values(
                            order_id=order_id,
                            board_type=parsed_board.value,
                            slot_name=slot_name,
                            agent_name=agent_name,
                            slot_payload=clean_slot_payload,
                            slot_revision=1,
                            produced_at_order_revision=current_revision,
                            updated_at=func.now(),
                        )
                        .on_conflict_do_update(
                            index_elements=[
                                "order_id",
                                "board_type",
                                "slot_name",
                            ],
                            set_={
                                "agent_name": agent_name,
                                "slot_payload": clean_slot_payload,
                                "slot_revision": (
                                    OrderAgentSlotModel.slot_revision + 1
                                ),
                                "produced_at_order_revision": current_revision,
                                "updated_at": func.now(),
                            },
                        )
                        .returning(OrderAgentSlotModel.slot_revision)
                    )

                    slot_revision_raw = (
                        await session.execute(upsert_stmt)
                    ).scalar_one()

                    new_slot_revision = self._require_strict_int(
                        slot_revision_raw,
                        "new_slot_revision",
                        min_val=1,
                    )

                    next_sequence = current_sequence + 1

                    order.last_aggregate_sequence = next_sequence
                    order.updated_at = func.now()

                    event_uuid = uuid4()
                    event_id = str(event_uuid)

                    session.add(
                        OutboxEventModel(
                            event_id=event_uuid,
                            order_id=order_id,
                            aggregate_sequence=next_sequence,
                            order_revision=current_revision,
                            slot_revision=new_slot_revision,
                            event_type="AGENT_SLOT_COMMITTED",
                            schema_version=_CURRENT_OUTBOX_EVENT_SCHEMA_VERSION,
                            payload={
                                "order_id": order_id,
                                "board_type": parsed_board.value,
                                "agent_name": agent_name,
                                "slot_name": slot_name,
                                "slot_revision": new_slot_revision,
                                "order_revision": current_revision,
                                "aggregate_sequence": next_sequence,
                                "slot_payload": clean_slot_payload,
                            },
                            status="PENDING",
                            attempt_count=0,
                            available_at=func.now(),
                        )
                    )

                    result_snapshot = {
                        "order_id": order_id,
                        "board_type": parsed_board.value,
                        "slot_name": slot_name,
                        "new_slot_revision": new_slot_revision,
                        "at_order_revision": current_revision,
                        "aggregate_sequence": next_sequence,
                        "outbox_event_id": event_id,
                    }

                    session.add(
                        ProcessedIdempotencyRecordModel(
                            idempotency_key=idempotency_key,
                            order_id=order_id,
                            operation_type="AGENT_SLOT_COMMIT",
                            payload_hash=payload_hash,
                            schema_version=_CURRENT_SCHEMA_VERSION,
                            result_snapshot=result_snapshot,
                        )
                    )

                    return AgentSlotTxResult(
                        order_id=order_id,
                        board_type=parsed_board,
                        slot_name=slot_name,
                        new_slot_revision=new_slot_revision,
                        at_order_revision=current_revision,
                        aggregate_sequence=next_sequence,
                        outbox_event_id=event_id,
                        replayed=False,
                    )

        except IntegrityError as exc:
            # Only the idempotency primary-key race is recoverable here.
            constraint = self._extract_pg_constraint_name(exc)

            if constraint != _IDEMPOTENCY_PK_CONSTRAINT:
                raise

            existing = await self._fetch_idempotency_in_fresh_session(
                idempotency_key
            )

            if existing is None:
                raise

            return self._deserialize_agent_slot_snapshot(
                existing,
                order_id,
                payload_hash,
                parsed_board,
                slot_name,
            )
