
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import (
    Any,
    AsyncIterator,
    Dict,
    Mapping,
    Optional,
    Protocol,
    Tuple,
)

import redis.asyncio as redis
from redis.exceptions import LockError, RedisError

from src.config.settings import get_settings
from src.core.logger import get_logger
from src.core.serialization import (
    CanonicalSerializationError,
    canonical_json_dumps,
    compute_canonical_hash,
)


logger = get_logger("blackboard")


# ============================================================================
# 1. Domain Types
# ============================================================================


class BoardType(str, Enum):
    ORCHESTRATOR = "orchestrator"
    PROCUREMENT = "procurement"
    ACCOUNTING = "accounting"


class ProjectionOutcome(str, Enum):
    APPLIED = "APPLIED"
    ALREADY_APPLIED = "ALREADY_APPLIED"
    STALE = "STALE"
    NEEDS_RECONCILIATION = "NEEDS_RECONCILIATION"


class BlackboardError(Exception):
    """Base exception for Blackboard operations."""


class BlackboardLockError(BlackboardError):
    """Unable to acquire the order-level Redis lock."""


class BlackboardAccessDeniedError(BlackboardError):
    """An agent attempted to write to an unauthorized slot."""


class StaleOrderRevisionError(BlackboardError):
    """The order revision changed before the agent result was committed."""


class DuplicateStepExecutionError(BlackboardError):
    """The same workflow step was already committed."""


class IdempotencyPayloadConflictError(BlackboardError):
    """An idempotency key was reused with a different payload."""


class SlotPayloadTooLargeError(BlackboardError):
    """The slot payload exceeds the configured size limit."""


class BlackboardSerializationError(BlackboardError):
    """A payload cannot be safely serialized as JSON."""


class BlackboardProjectionError(BlackboardError):
    """Redis projection could not be synchronized."""


# ============================================================================
# 2. Repository DTOs
# ============================================================================


@dataclass(frozen=True, slots=True)
class OrderUpdateTxResult:
    order_id: str
    new_order_revision: int
    aggregate_sequence: int
    outbox_event_id: str
    replayed: bool = False


@dataclass(frozen=True, slots=True)
class AgentSlotTxResult:
    order_id: str
    board_type: BoardType
    slot_name: str
    new_slot_revision: int
    at_order_revision: int
    aggregate_sequence: int
    outbox_event_id: str
    replayed: bool = False


@dataclass(frozen=True, slots=True)
class SlotSnapshotItem:
    board_type: BoardType
    slot_name: str
    slot_payload: Dict[str, Any]
    slot_revision: int
    produced_at_order_revision: int


@dataclass(frozen=True, slots=True)
class OrderProjectionSnapshot:
    order_id: str
    order_revision: int
    orchestrator_meta: Dict[str, Any]
    slots: Tuple[SlotSnapshotItem, ...]


# ============================================================================
# 3. Repository Contract
# ============================================================================


class BlackboardRepositoryProtocol(Protocol):
    """
    PostgreSQL persistence contract.

    Implementations must execute each commit operation inside one ACID
    transaction and write the corresponding Outbox event in that transaction.

    Idempotency behavior:
    - New key: commit and return the new result.
    - Existing key + same payload_hash: return the original committed result.
    - Existing key + different payload_hash: raise
      IdempotencyPayloadConflictError.
    """

    async def fetch_durable_order_revision(
        self,
        order_id: str,
    ) -> int:
        ...

    async def fetch_order_projection_snapshot(
        self,
        order_id: str,
    ) -> OrderProjectionSnapshot:
        ...

    async def commit_order_update_tx(
        self,
        order_id: str,
        order_updates: Dict[str, Any],
        orchestrator_meta_updates: Dict[str, Any],
        idempotency_key: str,
        payload_hash: str,
    ) -> OrderUpdateTxResult:
        ...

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
        ...


# ============================================================================
# 4. Agent Slot Ownership
# ============================================================================


ALLOWED_AGENT_SLOTS: Mapping[
    BoardType,
    Mapping[str, frozenset[str]],
] = MappingProxyType(
    {
        BoardType.ORCHESTRATOR: MappingProxyType(
            {
                "orchestrator_router": frozenset(
                    {
                        "routing_decision",
                        "parsed_intent",
                        "active_leaders",
                    }
                ),
            }
        ),
        BoardType.PROCUREMENT: MappingProxyType(
            {
                "internal_vendor_agent": frozenset(
                    {"internal_vendors"}
                ),
                "item_specs_agent": frozenset(
                    {"parsed_items_specs"}
                ),
                "quote_comparator_agent": frozenset(
                    {"quotes_comparison"}
                ),
                "external_vendor_agent": frozenset(
                    {"external_vendors"}
                ),
                "driver_selector_agent": frozenset(
                    {"driver_recommendation"}
                ),
            }
        ),
        BoardType.ACCOUNTING: MappingProxyType(
            {
                "custody_checker_agent": frozenset(
                    {"custody_analysis"}
                ),
                "threshold_classifier_agent": frozenset(
                    {"threshold_classification"}
                ),
                "rag_policy_agent": frozenset(
                    {"rag_policy_rules"}
                ),
                "invoice_auditor_agent": frozenset(
                    {"invoice_audit_report"}
                ),
            }
        ),
    }
)


# ============================================================================
# 5. Blackboard Manager
# ============================================================================


class BlackboardManager:
    """
    Redis Blackboard manager.

    Responsibilities:
    - Manage Redis projections.
    - Coordinate application-level operations using an order lock.
    - Enforce slot ownership.
    - Apply revision-aware projection updates.
    - Rebuild Redis state from PostgreSQL snapshots.

    PostgreSQL remains the only durable source of truth.
    """

    DEFAULT_LOCK_TIMEOUT_SECONDS = 30.0
    DEFAULT_BLOCKING_TIMEOUT_SECONDS = 5.0
    DEFAULT_DB_TIMEOUT_SECONDS = 10.0
    DEFAULT_ACTIVE_TTL_SECONDS = 7 * 24 * 60 * 60
    MAX_SLOT_BYTES = 64 * 1024

    # ------------------------------------------------------------------------
    # Lua: Order update projection
    # ------------------------------------------------------------------------

    _PROJECT_ORDER_UPDATE_SCRIPT = """
    local rev_key = KEYS[1]
    local board_key = KEYS[2]

    local incoming_rev = tonumber(ARGV[1])
    local incoming_meta = cjson.decode(ARGV[2])
    local ttl = tonumber(ARGV[3])

    local raw_rev = redis.call('GET', rev_key)

    if not raw_rev then
        return 'NEEDS_RECONCILIATION'
    end

    local current_rev = tonumber(raw_rev)

    if incoming_rev < current_rev then
        return 'STALE'
    end

    local raw_board = redis.call('GET', board_key)

    if incoming_rev == current_rev then
        if not raw_board then
            return 'NEEDS_RECONCILIATION'
        end

        redis.call('EXPIRE', rev_key, ttl)
        redis.call('EXPIRE', board_key, ttl)

        return 'ALREADY_APPLIED'
    end

    local board = raw_board and cjson.decode(raw_board) or {
        shared_meta = {},
        agent_slots = {},
        slot_revisions = {},
        slot_order_revisions = {}
    }

    board.shared_meta = board.shared_meta or {}
    board.agent_slots = board.agent_slots or {}
    board.slot_revisions = board.slot_revisions or {}
    board.slot_order_revisions = board.slot_order_revisions or {}

    for key, value in pairs(incoming_meta) do
        board.shared_meta[key] = value
    end

    board.shared_meta['order_revision'] = incoming_rev

    redis.call('SET', board_key, cjson.encode(board), 'EX', ttl)
    redis.call('SET', rev_key, incoming_rev, 'EX', ttl)

    return 'APPLIED'
    """

    # ------------------------------------------------------------------------
    # Lua: Agent slot projection
    # ------------------------------------------------------------------------

    _PROJECT_AGENT_SLOT_SCRIPT = """
    local rev_key = KEYS[1]
    local board_key = KEYS[2]

    local incoming_order_rev = tonumber(ARGV[1])
    local slot_name = ARGV[2]
    local incoming_slot_rev = tonumber(ARGV[3])
    local slot_payload = cjson.decode(ARGV[4])
    local ttl = tonumber(ARGV[5])

    local raw_rev = redis.call('GET', rev_key)

    if not raw_rev then
        return 'NEEDS_RECONCILIATION'
    end

    local current_order_rev = tonumber(raw_rev)

    if incoming_order_rev < current_order_rev then
        return 'STALE'
    end

    if incoming_order_rev > current_order_rev then
        return 'NEEDS_RECONCILIATION'
    end

    local raw_board = redis.call('GET', board_key)

    if not raw_board then
        return 'NEEDS_RECONCILIATION'
    end

    local board = cjson.decode(raw_board)

    board.agent_slots = board.agent_slots or {}
    board.slot_revisions = board.slot_revisions or {}
    board.slot_order_revisions = board.slot_order_revisions or {}

    local current_slot_rev =
        tonumber(board.slot_revisions[slot_name] or 0)

    local recorded_order_rev =
        tonumber(board.slot_order_revisions[slot_name] or 0)

    if incoming_slot_rev == current_slot_rev
       and recorded_order_rev == incoming_order_rev then
        return 'ALREADY_APPLIED'
    end

    if incoming_slot_rev < current_slot_rev then
        if recorded_order_rev == incoming_order_rev then
            return 'ALREADY_APPLIED'
        end

        return 'NEEDS_RECONCILIATION'
    end

    board.agent_slots[slot_name] = slot_payload
    board.slot_revisions[slot_name] = incoming_slot_rev
    board.slot_order_revisions[slot_name] = incoming_order_rev

    redis.call('SET', board_key, cjson.encode(board), 'EX', ttl)

    return 'APPLIED'
    """

    # ------------------------------------------------------------------------
    # Lua: Atomic snapshot replacement
    # ------------------------------------------------------------------------

    _REBUILD_SNAPSHOT_SCRIPT = """
    local rev_key = KEYS[1]

    local incoming_rev = tonumber(ARGV[1])
    local ttl = tonumber(ARGV[5])

    local current_raw = redis.call('GET', rev_key)
    local current_rev = current_raw and tonumber(current_raw) or 0

    if incoming_rev < current_rev then
        return 'STALE'
    end

    local board_keys = {KEYS[2], KEYS[3], KEYS[4]}
    local incoming_boards = {
        cjson.decode(ARGV[2]),
        cjson.decode(ARGV[3]),
        cjson.decode(ARGV[4])
    }

    -- If the revision is equal, do not overwrite a newer slot
    -- that may have been projected after the snapshot was read.
    if incoming_rev == current_rev then
        for i = 1, 3 do
            local raw_board = redis.call('GET', board_keys[i])

            if raw_board then
                local current_board = cjson.decode(raw_board)
                local snapshot_board = incoming_boards[i]

                local current_slot_revs =
                    current_board.slot_revisions or {}

                local current_slot_order_revs =
                    current_board.slot_order_revisions or {}

                local snapshot_slot_revs =
                    snapshot_board.slot_revisions or {}

                for slot_name, current_slot_rev in pairs(current_slot_revs) do
                    local current_slot_order_rev =
                        tonumber(current_slot_order_revs[slot_name] or 0)

                    local snapshot_slot_rev =
                        tonumber(snapshot_slot_revs[slot_name] or 0)

                    if current_slot_order_rev == incoming_rev
                       and tonumber(current_slot_rev) > snapshot_slot_rev then
                        return 'NEEDS_RECONCILIATION'
                    end
                end
            end
        end
    end

    -- All keys share the same Redis Cluster hash tag.
    -- The script executes atomically across the revision and board keys.
    redis.call('SET', rev_key, incoming_rev, 'EX', ttl)

    for i = 1, 3 do
        redis.call(
            'SET',
            board_keys[i],
            cjson.encode(incoming_boards[i]),
            'EX',
            ttl
        )
    end

    return 'APPLIED'
    """

    # ------------------------------------------------------------------------
    # Initialization
    # ------------------------------------------------------------------------

    def __init__(
        self,
        redis_client: redis.Redis,
        repository: BlackboardRepositoryProtocol,
        *,
        lock_timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
        blocking_timeout_seconds: float = DEFAULT_BLOCKING_TIMEOUT_SECONDS,
        db_timeout_seconds: float = DEFAULT_DB_TIMEOUT_SECONDS,
        active_ttl_seconds: int = DEFAULT_ACTIVE_TTL_SECONDS,
        max_slot_bytes: int = MAX_SLOT_BYTES,
        owns_redis_client: bool = False,
    ) -> None:
        if lock_timeout_seconds <= 0:
            raise ValueError("lock_timeout_seconds must be positive")

        if blocking_timeout_seconds <= 0:
            raise ValueError("blocking_timeout_seconds must be positive")

        if db_timeout_seconds <= 0:
            raise ValueError("db_timeout_seconds must be positive")

        if active_ttl_seconds <= 0:
            raise ValueError("active_ttl_seconds must be positive")

        if max_slot_bytes <= 0:
            raise ValueError("max_slot_bytes must be positive")

        self._redis = redis_client
        self._repo = repository

        self._lock_timeout = lock_timeout_seconds
        self._blocking_timeout = blocking_timeout_seconds
        self._db_timeout = db_timeout_seconds

        self._active_ttl = active_ttl_seconds
        self._max_slot_bytes = max_slot_bytes

        self._owns_redis_client = owns_redis_client

    @classmethod
    def from_settings(
        cls,
        repository: BlackboardRepositoryProtocol,
    ) -> "BlackboardManager":
        settings = get_settings()

        client = redis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
        )

        return cls(
            redis_client=client,
            repository=repository,
            owns_redis_client=True,
        )

    # ------------------------------------------------------------------------
    # Redis key builders
    # ------------------------------------------------------------------------

    @staticmethod
    def _validate_order_id(order_id: str) -> str:
        if not isinstance(order_id, str) or not order_id:
            raise ValueError("order_id must be a non-empty string")

        if len(order_id) > 128:
            raise ValueError("order_id is too long")

        # Prevent Redis Cluster hash-tag manipulation.
        if any(char in order_id for char in "{}\r\n"):
            raise ValueError("Invalid characters in order_id")

        return order_id

    @classmethod
    def _order_lock_key(cls, order_id: str) -> str:
        order_id = cls._validate_order_id(order_id)
        return f"lock:order:{{{order_id}}}"

    @classmethod
    def _order_revision_key(cls, order_id: str) -> str:
        order_id = cls._validate_order_id(order_id)
        return f"order:{{{order_id}}}:revision"

    @classmethod
    def _board_key(
        cls,
        board_type: BoardType,
        order_id: str,
    ) -> str:
        order_id = cls._validate_order_id(order_id)
        return f"bb:{{{order_id}}}:{board_type.value}"

    # ------------------------------------------------------------------------
    # Serialization and validation
    # ------------------------------------------------------------------------

    @staticmethod
    def _serialize_payload(payload: Any) -> str:
        try:
            return canonical_json_dumps(payload)
        except CanonicalSerializationError as exc:
            raise BlackboardSerializationError(
                str(exc)
            ) from exc

    @classmethod
    def compute_payload_hash(cls, payload: Any) -> str:
        try:
            return compute_canonical_hash(payload)
        except CanonicalSerializationError as exc:
            raise BlackboardSerializationError(
                str(exc)
            ) from exc

    @classmethod
    def _build_idempotency_key(
        cls,
        order_id: str,
        workflow_run_id: str,
        step_id: str,
    ) -> str:
        values = {
            "order_id": order_id,
            "workflow_run_id": workflow_run_id,
            "step_id": step_id,
        }

        return cls.compute_payload_hash(values)

    def _validate_slot_payload(
        self,
        slot_payload: Dict[str, Any],
    ) -> str:
        if not isinstance(slot_payload, dict):
            raise BlackboardSerializationError(
                "slot_payload must be a dictionary."
            )

        serialized = self._serialize_payload(slot_payload)

        payload_size = len(serialized.encode("utf-8"))

        if payload_size > self._max_slot_bytes:
            raise SlotPayloadTooLargeError(
                f"Slot payload exceeds {self._max_slot_bytes} bytes."
            )

        return serialized

    # ------------------------------------------------------------------------
    # Timeout-aware database operations
    # ------------------------------------------------------------------------

    async def _run_db_operation(self, operation: Any) -> Any:
        """
        Apply an application-level timeout to a repository operation.

        Important:
        asyncio timeout does not prove that PostgreSQL did not commit.
        Repository implementations must use safe transaction cleanup,
        database-side timeouts and durable idempotency.
        """
        return await asyncio.wait_for(
            operation,
            timeout=self._db_timeout,
        )

    # ------------------------------------------------------------------------
    # Order-level Redis lock
    # ------------------------------------------------------------------------

    @asynccontextmanager
    async def _order_lock(
        self,
        order_id: str,
    ) -> AsyncIterator[None]:
        lock = self._redis.lock(
            name=self._order_lock_key(order_id),
            timeout=self._lock_timeout,
            blocking_timeout=self._blocking_timeout,
        )

        try:
            acquired = await lock.acquire()
        except RedisError as exc:
            raise BlackboardLockError(
                f"Redis lock acquisition failed for order {order_id}."
            ) from exc

        if not acquired:
            raise BlackboardLockError(
                f"Could not acquire lock for order {order_id}."
            )

        try:
            yield
        finally:
            try:
                await lock.release()
            except LockError:
                # The lease may have expired.
                # PostgreSQL remains the final correctness barrier.
                logger.warning(
                    "blackboard_lock_release_failed",
                    order_id=order_id,
                )

    # =========================================================================
    # 6. Read Operations
    # =========================================================================

    async def read_board(
        self,
        board_type: BoardType,
        order_id: str,
    ) -> Optional[Dict[str, Any]]:
        raw = await self._redis.get(
            self._board_key(board_type, order_id)
        )

        if raw is None:
            return None

        try:
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            logger.error(
                "blackboard_invalid_json",
                order_id=order_id,
                board_type=board_type.value,
            )
            raise BlackboardProjectionError(
                "Redis Blackboard contains invalid JSON."
            ) from exc

    async def get_durable_order_revision(
        self,
        order_id: str,
    ) -> int:
        revision = await self._run_db_operation(
            self._repo.fetch_durable_order_revision(order_id)
        )

        if not isinstance(revision, int) or revision < 0:
            raise BlackboardError(
                "Repository returned an invalid order revision."
            )

        return revision

    # =========================================================================
    # 7. Projection Application
    # =========================================================================

    async def apply_order_update_projection(
        self,
        order_id: str,
        incoming_order_revision: int,
        orchestrator_meta_updates: Dict[str, Any],
    ) -> ProjectionOutcome:
        if incoming_order_revision < 0:
            raise ValueError("Invalid order revision")

        meta_json = self._serialize_payload(
            orchestrator_meta_updates
        )

        raw_outcome = await self._redis.eval(
            self._PROJECT_ORDER_UPDATE_SCRIPT,
            2,
            self._order_revision_key(order_id),
            self._board_key(
                BoardType.ORCHESTRATOR,
                order_id,
            ),
            incoming_order_revision,
            meta_json,
            self._active_ttl,
        )

        return ProjectionOutcome(str(raw_outcome))

    async def apply_agent_slot_projection(
        self,
        order_id: str,
        board_type: BoardType,
        incoming_order_revision: int,
        slot_name: str,
        incoming_slot_revision: int,
        slot_payload: Dict[str, Any],
    ) -> ProjectionOutcome:
        if incoming_order_revision < 0:
            raise ValueError("Invalid order revision")

        if incoming_slot_revision <= 0:
            raise ValueError("Invalid slot revision")

        payload_json = self._validate_slot_payload(
            slot_payload
        )

        raw_outcome = await self._redis.eval(
            self._PROJECT_AGENT_SLOT_SCRIPT,
            2,
            self._order_revision_key(order_id),
            self._board_key(board_type, order_id),
            incoming_order_revision,
            slot_name,
            incoming_slot_revision,
            payload_json,
            self._active_ttl,
        )

        return ProjectionOutcome(str(raw_outcome))

    # =========================================================================
    # 8. Snapshot Reconciliation
    # =========================================================================

    async def rebuild_projection_from_snapshot(
        self,
        order_id: str,
    ) -> ProjectionOutcome:
        """
        Rebuild all Redis boards from one consistent PostgreSQL snapshot.

        The snapshot must be read from a REPEATABLE READ transaction.
        Redis replacement is atomic and revision-aware.
        """

        async with self._order_lock(order_id):
            snapshot = await self._run_db_operation(
                self._repo.fetch_order_projection_snapshot(
                    order_id
                )
            )

            if snapshot.order_id != order_id:
                raise BlackboardError(
                    "Snapshot order_id does not match requested order."
                )

            if snapshot.order_revision < 0:
                raise BlackboardError(
                    "Snapshot contains an invalid order revision."
                )

            boards: Dict[BoardType, Dict[str, Any]] = {
                board_type: {
                    "shared_meta": {},
                    "agent_slots": {},
                    "slot_revisions": {},
                    "slot_order_revisions": {},
                }
                for board_type in BoardType
            }

            boards[BoardType.ORCHESTRATOR][
                "shared_meta"
            ].update(snapshot.orchestrator_meta)

            for item in snapshot.slots:
                if item.slot_revision <= 0:
                    raise BlackboardError(
                        "Snapshot contains an invalid slot revision."
                    )

                if (
                    item.produced_at_order_revision
                    > snapshot.order_revision
                ):
                    raise BlackboardError(
                        "Snapshot contains a slot from a future order revision."
                    )

                self._validate_slot_payload(item.slot_payload)

                target = boards[item.board_type]

                target["agent_slots"][item.slot_name] = (
                    item.slot_payload
                )

                target["slot_revisions"][item.slot_name] = (
                    item.slot_revision
                )

                target["slot_order_revisions"][item.slot_name] = (
                    item.produced_at_order_revision
                )

            boards[BoardType.ORCHESTRATOR][
                "shared_meta"
            ]["order_revision"] = snapshot.order_revision

            serialized_boards = {
                board_type: self._serialize_payload(board_data)
                for board_type, board_data in boards.items()
            }

            raw_outcome = await self._redis.eval(
                self._REBUILD_SNAPSHOT_SCRIPT,
                4,
                self._order_revision_key(order_id),
                self._board_key(
                    BoardType.ORCHESTRATOR,
                    order_id,
                ),
                self._board_key(
                    BoardType.PROCUREMENT,
                    order_id,
                ),
                self._board_key(
                    BoardType.ACCOUNTING,
                    order_id,
                ),
                snapshot.order_revision,
                serialized_boards[BoardType.ORCHESTRATOR],
                serialized_boards[BoardType.PROCUREMENT],
                serialized_boards[BoardType.ACCOUNTING],
                self._active_ttl,
            )

            outcome = ProjectionOutcome(str(raw_outcome))

            if outcome == ProjectionOutcome.NEEDS_RECONCILIATION:
                logger.warning(
                    "blackboard_snapshot_reconciliation_raced",
                    order_id=order_id,
                    snapshot_revision=snapshot.order_revision,
                )

            elif outcome == ProjectionOutcome.APPLIED:
                logger.info(
                    "blackboard_projection_rebuilt",
                    order_id=order_id,
                    order_revision=snapshot.order_revision,
                    restored_slots=len(snapshot.slots),
                )

            return outcome

    # =========================================================================
    # 9. Durable Order Update
    # =========================================================================

    async def update_order_and_project(
        self,
        order_id: str,
        workflow_run_id: str,
        step_id: str,
        order_updates: Dict[str, Any],
        orchestrator_meta_updates: Dict[str, Any],
    ) -> OrderUpdateTxResult:
        """
        Commit the order update in PostgreSQL, then update Redis.

        PostgreSQL commit + Outbox insertion are the durable operation.
        Redis projection failure is recoverable by OutboxRelay.
        """

        self._validate_order_id(order_id)

        if not workflow_run_id or not step_id:
            raise ValueError(
                "workflow_run_id and step_id are required."
            )

        self._serialize_payload(order_updates)
        self._serialize_payload(orchestrator_meta_updates)

        idempotency_key = self._build_idempotency_key(
            order_id,
            workflow_run_id,
            step_id,
        )

        # Both persisted update components must participate in idempotency.
        payload_hash = self.compute_payload_hash(
            {
                "order_updates": order_updates,
                "orchestrator_meta_updates": orchestrator_meta_updates,
            }
        )

        async with self._order_lock(order_id):
            tx_result = await self._run_db_operation(
                self._repo.commit_order_update_tx(
                    order_id=order_id,
                    order_updates=order_updates,
                    orchestrator_meta_updates=orchestrator_meta_updates,
                    idempotency_key=idempotency_key,
                    payload_hash=payload_hash,
                )
            )

            try:
                outcome = await self.apply_order_update_projection(
                    order_id=order_id,
                    incoming_order_revision=(
                        tx_result.new_order_revision
                    ),
                    orchestrator_meta_updates=(
                        orchestrator_meta_updates
                    ),
                )

                if outcome == ProjectionOutcome.NEEDS_RECONCILIATION:
                    await self.rebuild_projection_from_snapshot(
                        order_id
                    )

            except (RedisError, BlackboardError) as exc:
                logger.warning(
                    "order_projection_deferred_to_outbox",
                    order_id=order_id,
                    revision=tx_result.new_order_revision,
                    outbox_event_id=tx_result.outbox_event_id,
                    error=str(exc),
                )

            return tx_result

    # =========================================================================
    # 10. Durable Agent Slot Commit
    # =========================================================================

    async def commit_agent_slot(
        self,
        board_type: BoardType,
        order_id: str,
        workflow_run_id: str,
        step_id: str,
        agent_name: str,
        slot_name: str,
        slot_payload: Dict[str, Any],
        expected_order_revision: int,
    ) -> AgentSlotTxResult:
        """
        Commit an agent result.

        PostgreSQL validates the expected order revision and performs
        durable idempotency, slot persistence and Outbox insertion.

        Redis is updated only after the durable transaction succeeds.
        """

        self._validate_order_id(order_id)

        if not workflow_run_id or not step_id:
            raise ValueError(
                "workflow_run_id and step_id are required."
            )

        if (
            isinstance(expected_order_revision, bool)
            or not isinstance(expected_order_revision, int)
            or expected_order_revision < 1
        ):
            raise ValueError("expected_order_revision must be a positive integer >= 1")

        allowed_slots = ALLOWED_AGENT_SLOTS.get(
            board_type,
            {},
        ).get(agent_name, frozenset())

        if slot_name not in allowed_slots:
            raise BlackboardAccessDeniedError(
                f"Agent '{agent_name}' cannot write slot "
                f"'{slot_name}' on board '{board_type.value}'."
            )

        self._validate_slot_payload(slot_payload)

        idempotency_key = self._build_idempotency_key(
            order_id,
            workflow_run_id,
            step_id,
        )

        payload_hash = self.compute_payload_hash(
            {
                "board_type": board_type.value,
                "agent_name": agent_name,
                "slot_name": slot_name,
                "expected_order_revision": expected_order_revision,
                "slot_payload": slot_payload,
            }
        )

        async with self._order_lock(order_id):
            tx_result = await self._run_db_operation(
                self._repo.commit_agent_slot_tx(
                    order_id=order_id,
                    board_type=board_type,
                    agent_name=agent_name,
                    slot_name=slot_name,
                    slot_payload=slot_payload,
                    expected_order_revision=(
                        expected_order_revision
                    ),
                    idempotency_key=idempotency_key,
                    payload_hash=payload_hash,
                )
            )

            if (
                not tx_result.replayed
                and tx_result.at_order_revision
                != expected_order_revision
            ):
                raise BlackboardError(
                    "Repository returned an unexpected order revision."
                )

            try:
                outcome = await self.apply_agent_slot_projection(
                    order_id=order_id,
                    board_type=board_type,
                    incoming_order_revision=(
                        tx_result.at_order_revision
                    ),
                    slot_name=slot_name,
                    incoming_slot_revision=(
                        tx_result.new_slot_revision
                    ),
                    slot_payload=slot_payload,
                )

                if outcome == ProjectionOutcome.NEEDS_RECONCILIATION:
                    await self.rebuild_projection_from_snapshot(
                        order_id
                    )

            except (RedisError, BlackboardError) as exc:
                logger.warning(
                    "agent_slot_projection_deferred_to_outbox",
                    order_id=order_id,
                    board_type=board_type.value,
                    slot_name=slot_name,
                    outbox_event_id=tx_result.outbox_event_id,
                    error=str(exc),
                )

            return tx_result

    # =========================================================================
    # 11. Lifecycle Primitives
    # =========================================================================

    async def set_board_ttl_if_exists(
        self,
        board_type: BoardType,
        order_id: str,
        ttl_seconds: int,
    ) -> bool:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")

        return bool(
            await self._redis.expire(
                self._board_key(board_type, order_id),
                ttl_seconds,
            )
        )

    async def delete_order_projection(
        self,
        order_id: str,
    ) -> int:
        """
        Delete Redis projection keys.

        This is a low-level lifecycle primitive. Authorization and retention
        decisions belong to LifecycleMonitor.
        """

        keys = [
            self._order_revision_key(order_id),
            self._board_key(
                BoardType.ORCHESTRATOR,
                order_id,
            ),
            self._board_key(
                BoardType.PROCUREMENT,
                order_id,
            ),
            self._board_key(
                BoardType.ACCOUNTING,
                order_id,
            ),
        ]

        deleted_count = await self._redis.delete(*keys)

        logger.info(
            "order_projection_deleted",
            order_id=order_id,
            deleted_keys=deleted_count,
        )

        return deleted_count

    # =========================================================================
    # 12. Resource Management
    # =========================================================================

    async def close(self) -> None:
        """
        Close Redis only when this manager created and owns the client.
        """

        if self._owns_redis_client:
            await self._redis.aclose()
