
from __future__ import annotations

import asyncio
import json
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import (
    Any,
    Callable,
    Coroutine,
    Dict,
    Mapping,
    Optional,
    Tuple,
)

import redis.asyncio as redis
import yaml
from jinja2 import (
    SandboxedEnvironment,
    StrictUndefined,
    Template,
    TemplateError,
)
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.prompts import ChatPromptTemplate

from src.core.logger import get_logger


logger = get_logger("prompt_loader")


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

PROMPTS_DIR = (
    Path(__file__).resolve().parent.parent / "prompts"
).resolve()

_SAFE_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]+$")

PROMPT_INVALIDATION_CHANNEL = "channel:prompt_invalidated"

SWR_TTL_SECONDS = 60.0
REDIS_TTL_SECONDS = 3600

MAX_PROMPT_FILE_SIZE = 1024 * 1024
MAX_PROMPT_CACHE_SIZE = 256
MAX_COMPILED_CACHE_SIZE = 512


# ---------------------------------------------------------------------
# Dependency contracts
# ---------------------------------------------------------------------

# version=None:
#     Return the latest published prompt version.
#
# version=int:
#     Return the exact historical prompt version.
#
DBFetcher = Callable[
    [str, str, Optional[int]],
    Coroutine[Any, Any, Optional[Dict[str, Any]]],
]


# Must return all requested prompts from one consistent DB snapshot.
#
# Example:
# {
#     "procurement": {
#         "version": 5,
#         "system_prompt": "...",
#         "user_template": "...",
#     },
#     "accounting": {
#         "version": 3,
#         "system_prompt": "...",
#         "user_template": "...",
#     },
# }
SnapshotFetcher = Callable[
    [Tuple[str, ...], str],
    Coroutine[Any, Any, Dict[str, Dict[str, Any]]],
]


# ---------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------

class PromptServiceError(Exception):
    """Raised when prompt loading, validation, or rendering fails."""


class _DatabaseUnavailable(Exception):
    """Internal signal: the authoritative database could not be reached."""


class _PromptNotFound(Exception):
    """Internal signal: the requested prompt/version does not exist."""


# ---------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class ManagedPrompt:
    key: str
    label: str
    version: int
    system_prompt: str
    user_template: str
    source: str

    def to_langchain_template(self) -> ChatPromptTemplate:
        """
        Build a LangChain prompt from already-rendered literal messages.

        Fixed message objects prevent LangChain from interpreting
        braces in prompt content as another template.
        """
        messages = [
            SystemMessage(content=self.system_prompt)
        ]

        if self.user_template:
            messages.append(
                HumanMessage(content=self.user_template)
            )

        template = ChatPromptTemplate.from_messages(messages)

        template.metadata = {
            "prompt_key": self.key,
            "prompt_label": self.label,
            "prompt_version": self.version,
            "prompt_source": self.source,
        }

        return template


@dataclass(frozen=True, slots=True)
class WorkflowPromptSnapshot:
    """
    Immutable mapping of prompt keys to exact prompt versions.

    The snapshot is pinned to a workflow and must be reused by
    every agent participating in that workflow.
    """

    workflow_id: str
    label: str
    prompts: Mapping[str, ManagedPrompt]
    created_at: float

    @property
    def versions(self) -> Mapping[str, int]:
        return MappingProxyType({
            key: prompt.version
            for key, prompt in self.prompts.items()
        })

    def get(self, prompt_key: str) -> ManagedPrompt:
        prompt = self.prompts.get(prompt_key)

        if prompt is None:
            raise PromptServiceError(
                f"Prompt '{prompt_key}' is not part of this workflow snapshot."
            )

        return prompt

    def to_dict(self) -> Dict[str, Any]:
        """
        Serialize only the version mapping.

        Prompt contents remain in the authoritative version store.
        """
        return {
            "workflow_id": self.workflow_id,
            "label": self.label,
            "created_at": self.created_at,
            "versions": dict(self.versions),
        }


@dataclass(frozen=True, slots=True)
class _CacheEntry:
    prompt: ManagedPrompt
    fetched_at: float


@dataclass(frozen=True, slots=True)
class _CompiledPrompt:
    system_template: Template
    user_template: Optional[Template]


# ---------------------------------------------------------------------
# Dynamic Prompt Service
# ---------------------------------------------------------------------

class DynamicPromptService:
    """
    Dynamic prompt service.

    Architecture:
        PostgreSQL:
            Authoritative version store.

        Redis:
            Shared latest-version cache and invalidation transport.

        Local memory:
            Per-worker SWR cache.

        YAML:
            Emergency fallback for the exact compatible version.

    Consistency:
        Independent prompt versioning.
        Workflow-level snapshot pinning.
    """

    SWR_TTL_SECONDS = SWR_TTL_SECONDS
    REDIS_TTL_SECONDS = REDIS_TTL_SECONDS

    MAX_PROMPT_FILE_SIZE = MAX_PROMPT_FILE_SIZE
    MAX_PROMPT_CACHE_SIZE = MAX_PROMPT_CACHE_SIZE
    MAX_COMPILED_CACHE_SIZE = MAX_COMPILED_CACHE_SIZE

    # Atomically update the minimum known published version.
    _UPDATE_MIN_VERSION_SCRIPT = """
    local current = redis.call('GET', KEYS[1])
    local incoming = tonumber(ARGV[1])

    if not current or incoming > tonumber(current) then
        redis.call('SET', KEYS[1], incoming)
        return incoming
    end

    return tonumber(current)
    """

    # Atomically cache a prompt only if it is not older than
    # the minimum published version known to Redis.
    _WRITE_CACHE_SCRIPT = """
    local minimum = redis.call('GET', KEYS[2])
    local incoming = tonumber(ARGV[1])

    if minimum and incoming < tonumber(minimum) then
        return 0
    end

    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
    return 1
    """

    # Update the minimum version, invalidate the shared cache,
    # and publish the event as one Redis operation.
    _PUBLISH_UPDATE_SCRIPT = """
    local current = redis.call('GET', KEYS[1])
    local incoming = tonumber(ARGV[1])

    if not current or incoming > tonumber(current) then
        redis.call('SET', KEYS[1], incoming)
    end

    redis.call('DEL', KEYS[2])

    redis.call(
        'PUBLISH',
        ARGV[2],
        ARGV[3]
    )

    return 1
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        db_fetcher: Optional[DBFetcher] = None,
        snapshot_fetcher: Optional[SnapshotFetcher] = None,
    ):
        self._redis = redis_client
        self._db_fetcher = db_fetcher
        self._snapshot_fetcher = snapshot_fetcher

        self._local_cache: OrderedDict[
            str, _CacheEntry
        ] = OrderedDict()

        self._compiled_cache: OrderedDict[
            Tuple[str, str, int], _CompiledPrompt
        ] = OrderedDict()

        self._key_locks: Dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()

        # One refresh task per prompt key.
        self._refresh_tasks: Dict[
            str, asyncio.Task[Any]
        ] = {}

        self._background_tasks: set[
            asyncio.Task[Any]
        ] = set()

        self._jinja_env = SandboxedEnvironment(
            undefined=StrictUndefined,
            autoescape=False,
            trim_blocks=True,
            lstrip_blocks=True,
        )

        self._closed = False

    # -----------------------------------------------------------------
    # Validation and key construction
    # -----------------------------------------------------------------

    @staticmethod
    def _validate_key(prompt_key: str) -> None:
        if (
            not isinstance(prompt_key, str)
            or not prompt_key
            or not _SAFE_NAME_RE.fullmatch(prompt_key)
        ):
            raise PromptServiceError("Invalid prompt key.")

    @staticmethod
    def _validate_label(label: str) -> None:
        if (
            not isinstance(label, str)
            or not label
            or not _SAFE_NAME_RE.fullmatch(label)
        ):
            raise PromptServiceError("Invalid prompt label.")

    @classmethod
    def _cache_key(
        cls,
        prompt_key: str,
        label: str,
    ) -> str:
        cls._validate_key(prompt_key)
        cls._validate_label(label)
        return f"prompt:{{{label}:{prompt_key}}}:data"

    @classmethod
    def _minimum_version_key(
        cls,
        prompt_key: str,
        label: str,
    ) -> str:
        cls._validate_key(prompt_key)
        cls._validate_label(label)
        return f"prompt:{{{label}:{prompt_key}}}:min_version"

    # -----------------------------------------------------------------
    # Per-key locks
    # -----------------------------------------------------------------

    async def _get_key_lock(
        self,
        key: str,
    ) -> asyncio.Lock:
        async with self._locks_guard:
            lock = self._key_locks.get(key)

            if lock is None:
                lock = asyncio.Lock()
                self._key_locks[key] = lock

            return lock

    # -----------------------------------------------------------------
    # Prompt data validation
    # -----------------------------------------------------------------

    @classmethod
    def _build_prompt(
        cls,
        prompt_key: str,
        label: str,
        data: Dict[str, Any],
        source: str,
        expected_version: Optional[int] = None,
    ) -> ManagedPrompt:
        if not isinstance(data, dict):
            raise PromptServiceError(
                "Prompt data must be a dictionary."
            )

        version = data.get("version")
        system_prompt = data.get("system_prompt")
        user_template = data.get("user_template", "")

        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version < 1
        ):
            raise PromptServiceError(
                "Prompt version must be a positive integer."
            )

        if (
            expected_version is not None
            and version != expected_version
        ):
            raise PromptServiceError(
                "Retrieved prompt version does not match pinned version."
            )

        if (
            not isinstance(system_prompt, str)
            or not system_prompt.strip()
        ):
            raise PromptServiceError(
                "system_prompt must be a non-empty string."
            )

        if not isinstance(user_template, str):
            raise PromptServiceError(
                "user_template must be a string."
            )

        content_size = (
            len(system_prompt.encode("utf-8"))
            + len(user_template.encode("utf-8"))
        )

        if content_size > cls.MAX_PROMPT_FILE_SIZE:
            raise PromptServiceError(
                "Prompt content exceeds the configured size limit."
            )

        return ManagedPrompt(
            key=prompt_key,
            label=label,
            version=version,
            system_prompt=system_prompt.strip(),
            user_template=user_template.strip(),
            source=source,
        )

    # -----------------------------------------------------------------
    # YAML fallback
    # -----------------------------------------------------------------

    def _load_from_yaml_fallback(
        self,
        prompt_key: str,
        label: str,
        expected_version: Optional[int] = None,
    ) -> ManagedPrompt:
        self._validate_key(prompt_key)
        self._validate_label(label)

        target_path = (
            PROMPTS_DIR / f"{prompt_key}.yaml"
        ).resolve()

        if target_path.parent != PROMPTS_DIR:
            raise PromptServiceError(
                "Invalid YAML fallback path."
            )

        try:
            if not target_path.is_file():
                raise PromptServiceError(
                    f"YAML fallback not found for '{prompt_key}'."
                )

            if (
                target_path.stat().st_size
                > self.MAX_PROMPT_FILE_SIZE
            ):
                raise PromptServiceError(
                    "YAML fallback exceeds the configured size limit."
                )

            with target_path.open(
                "r",
                encoding="utf-8",
            ) as file_obj:
                raw_data = yaml.safe_load(file_obj)

            if not isinstance(raw_data, dict):
                raise PromptServiceError(
                    "YAML fallback must contain a dictionary."
                )

            return self._build_prompt(
                prompt_key=prompt_key,
                label=label,
                data=raw_data,
                source="yaml_fallback",
                expected_version=expected_version,
            )

        except (
            OSError,
            UnicodeDecodeError,
            yaml.YAMLError,
        ) as exc:
            logger.error(
                "prompt_yaml_fallback_failed",
                prompt_key=prompt_key,
                label=label,
                error_type=type(exc).__name__,
            )

            raise PromptServiceError(
                "Unable to load YAML fallback."
            ) from exc

    # -----------------------------------------------------------------
    # Redis minimum version
    # -----------------------------------------------------------------

    async def _get_minimum_version(
        self,
        prompt_key: str,
        label: str,
    ) -> int:
        try:
            value = await self._redis.get(
                self._minimum_version_key(
                    prompt_key,
                    label,
                )
            )

            if value is None:
                return 0

            version = int(value)

            if version < 1:
                raise ValueError("Invalid minimum version.")

            return version

        except Exception as exc:
            logger.warning(
                "prompt_minimum_version_unavailable",
                prompt_key=prompt_key,
                label=label,
                error_type=type(exc).__name__,
            )

            # Redis is not the source of truth.
            # The database remains authoritative.
            return 0

    # -----------------------------------------------------------------
    # Redis prompt cache
    # -----------------------------------------------------------------

    async def _read_redis_prompt(
        self,
        prompt_key: str,
        label: str,
        minimum_version: int,
    ) -> Optional[ManagedPrompt]:
        cache_key = self._cache_key(
            prompt_key,
            label,
        )

        try:
            cached_json = await self._redis.get(cache_key)

            if not cached_json:
                return None

            if isinstance(cached_json, bytes):
                cached_json = cached_json.decode("utf-8")

            data = json.loads(cached_json)

            prompt = self._build_prompt(
                prompt_key=prompt_key,
                label=label,
                data=data,
                source="redis_cache",
            )

            if prompt.version < minimum_version:
                return None

            return prompt

        except Exception as exc:
            logger.warning(
                "prompt_redis_read_failed",
                prompt_key=prompt_key,
                label=label,
                error_type=type(exc).__name__,
            )

            return None

    async def _write_redis_prompt(
        self,
        prompt: ManagedPrompt,
    ) -> None:
        cache_key = self._cache_key(
            prompt.key,
            prompt.label,
        )

        minimum_key = self._minimum_version_key(
            prompt.key,
            prompt.label,
        )

        payload = json.dumps(
            {
                "version": prompt.version,
                "system_prompt": prompt.system_prompt,
                "user_template": prompt.user_template,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )

        try:
            await self._redis.eval(
                self._WRITE_CACHE_SCRIPT,
                2,
                cache_key,
                minimum_key,
                prompt.version,
                payload,
                self.REDIS_TTL_SECONDS,
            )

        except Exception as exc:
            logger.warning(
                "prompt_redis_write_failed",
                prompt_key=prompt.key,
                label=prompt.label,
                error_type=type(exc).__name__,
            )

    # -----------------------------------------------------------------
    # PostgreSQL fetch
    # -----------------------------------------------------------------

    async def _fetch_from_database(
        self,
        prompt_key: str,
        label: str,
        version: Optional[int] = None,
    ) -> ManagedPrompt:
        if self._db_fetcher is None:
            raise _DatabaseUnavailable("Database fetcher is not configured.")

        try:
            db_row = await self._db_fetcher(
                prompt_key,
                label,
                version,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "prompt_db_fetch_failed",
                prompt_key=prompt_key,
                label=label,
                version=version,
                error_type=type(exc).__name__,
            )
            raise _DatabaseUnavailable(
                "The authoritative prompt database is unavailable."
            ) from exc

        if db_row is None:
            raise _PromptNotFound(
                f"Prompt '{prompt_key}' version '{version or 'latest'}' was not found."
            )

        return self._build_prompt(
            prompt_key=prompt_key,
            label=label,
            data=db_row,
            source="postgres_db",
            expected_version=version,
        )

    # -----------------------------------------------------------------
    # Local cache
    # -----------------------------------------------------------------

    def _put_local_cache(
        self,
        cache_key: str,
        prompt: ManagedPrompt,
    ) -> None:
        self._local_cache[cache_key] = _CacheEntry(
            prompt=prompt,
            fetched_at=time.monotonic(),
        )

        self._local_cache.move_to_end(cache_key)

        while (
            len(self._local_cache)
            > self.MAX_PROMPT_CACHE_SIZE
        ):
            self._local_cache.popitem(last=False)

    def _get_local_cache(
        self,
        cache_key: str,
    ) -> Optional[_CacheEntry]:
        entry = self._local_cache.get(cache_key)

        if entry is not None:
            self._local_cache.move_to_end(cache_key)

        return entry

    # -----------------------------------------------------------------
    # Jinja compilation cache
    # -----------------------------------------------------------------

    def _get_compiled_prompt(
        self,
        prompt: ManagedPrompt,
    ) -> _CompiledPrompt:
        cache_key = (
            prompt.key,
            prompt.label,
            prompt.version,
        )

        compiled = self._compiled_cache.get(cache_key)

        if compiled is not None:
            self._compiled_cache.move_to_end(cache_key)
            return compiled

        try:
            system_template = self._jinja_env.from_string(
                prompt.system_prompt
            )

            user_template = (
                self._jinja_env.from_string(
                    prompt.user_template
                )
                if prompt.user_template
                else None
            )

            compiled = _CompiledPrompt(
                system_template=system_template,
                user_template=user_template,
            )

            self._compiled_cache[cache_key] = compiled
            self._compiled_cache.move_to_end(cache_key)

            while (
                len(self._compiled_cache)
                > self.MAX_COMPILED_CACHE_SIZE
            ):
                self._compiled_cache.popitem(last=False)

            return compiled

        except TemplateError as exc:
            logger.error(
                "prompt_template_compile_failed",
                prompt_key=prompt.key,
                version=prompt.version,
                error_type=type(exc).__name__,
            )

            raise PromptServiceError(
                "Prompt template compilation failed."
            ) from exc

    # -----------------------------------------------------------------
    # Rendering
    # -----------------------------------------------------------------

    def _render_prompt(
        self,
        prompt: ManagedPrompt,
        variables: Dict[str, Any],
    ) -> ManagedPrompt:
        if not isinstance(variables, dict):
            raise PromptServiceError(
                "Prompt variables must be a dictionary."
            )

        compiled = self._get_compiled_prompt(prompt)

        try:
            rendered_system = (
                compiled.system_template.render(
                    **variables
                ).strip()
            )

            rendered_user = ""

            if compiled.user_template is not None:
                rendered_user = (
                    compiled.user_template.render(
                        **variables
                    ).strip()
                )

            return ManagedPrompt(
                key=prompt.key,
                label=prompt.label,
                version=prompt.version,
                system_prompt=rendered_system,
                user_template=rendered_user,
                source=prompt.source,
            )

        except TemplateError as exc:
            logger.error(
                "prompt_render_failed",
                prompt_key=prompt.key,
                version=prompt.version,
                error_type=type(exc).__name__,
            )

            raise PromptServiceError(
                "Prompt variable rendering failed."
            ) from exc

    # -----------------------------------------------------------------
    # Fetch latest version
    # -----------------------------------------------------------------

    async def _fetch_latest_prompt(
        self,
        prompt_key: str,
        label: str,
    ) -> ManagedPrompt:
        minimum_version = await self._get_minimum_version(
            prompt_key,
            label,
        )

        prompt = await self._read_redis_prompt(
            prompt_key,
            label,
            minimum_version,
        )

        if prompt is not None:
            return prompt

        try:
            prompt = await self._fetch_from_database(
                prompt_key,
                label,
                version=None,
            )
        except _PromptNotFound as exc:
            # A configured, reachable database is authoritative.
            # Do not silently replace a missing DB record with YAML.
            raise PromptServiceError(
                "The requested prompt is not published in the database."
            ) from exc
        except _DatabaseUnavailable:
            # YAML is an emergency fallback only when the DB is unavailable.
            prompt = self._load_from_yaml_fallback(
                prompt_key,
                label,
            )

        if prompt.version < minimum_version:
            raise PromptServiceError(
                "Retrieved prompt is older than the minimum published version."
            )

        # Compile before caching so malformed templates cannot become active.
        self._get_compiled_prompt(prompt)

        if prompt.source == "postgres_db":
            await self._write_redis_prompt(prompt)

        return prompt

    # -----------------------------------------------------------------
    # Fetch exact historical version
    # -----------------------------------------------------------------

    async def _fetch_exact_version(
        self,
        prompt_key: str,
        label: str,
        version: int,
    ) -> ManagedPrompt:
        try:
            prompt = await self._fetch_from_database(
                prompt_key,
                label,
                version=version,
            )
        except _PromptNotFound as exc:
            raise PromptServiceError(
                f"Prompt '{prompt_key}' version {version} does not exist."
            ) from exc
        except _DatabaseUnavailable:
            # Historical YAML fallback is permitted only for an exact match.
            prompt = self._load_from_yaml_fallback(
                prompt_key,
                label,
                expected_version=version,
            )

        self._get_compiled_prompt(prompt)
        return prompt

    # -----------------------------------------------------------------
    # SWR refresh
    # -----------------------------------------------------------------

    def _track_task(
        self,
        task: asyncio.Task[Any],
    ) -> None:
        self._background_tasks.add(task)

        task.add_done_callback(
            self._background_tasks.discard
        )

    def _schedule_refresh(
        self,
        prompt_key: str,
        label: str,
        cache_key: str,
    ) -> None:
        existing_task = self._refresh_tasks.get(cache_key)

        if existing_task is not None and not existing_task.done():
            return

        task = asyncio.create_task(
            self._background_swr_refresh(
                prompt_key,
                label,
                cache_key,
            )
        )

        self._refresh_tasks[cache_key] = task
        self._track_task(task)

        def cleanup(done_task: asyncio.Task[Any]) -> None:
            if self._refresh_tasks.get(cache_key) is done_task:
                self._refresh_tasks.pop(cache_key, None)

            if not done_task.cancelled():
                try:
                    done_task.exception()
                except Exception:
                    pass

        task.add_done_callback(cleanup)

    async def _background_swr_refresh(
        self,
        prompt_key: str,
        label: str,
        cache_key: str,
    ) -> None:
        lock = await self._get_key_lock(cache_key)

        try:
            async with lock:
                # PostgreSQL is authoritative.
                # Do not trust the shared Redis cache during reconciliation.
                try:
                    latest = await self._fetch_from_database(
                        prompt_key,
                        label,
                        version=None,
                    )
                except _DatabaseUnavailable:
                    logger.warning(
                        "prompt_swr_database_refresh_unavailable",
                        prompt_key=prompt_key,
                        label=label,
                    )
                    return

                self._get_compiled_prompt(latest)

                current = self._get_local_cache(cache_key)

                # Never downgrade the local cache.
                if (
                    current is not None
                    and latest.version < current.prompt.version
                ):
                    return

                self._put_local_cache(
                    cache_key,
                    latest,
                )

                await self._write_redis_prompt(latest)

                logger.info(
                    "prompt_swr_refresh_completed",
                    prompt_key=prompt_key,
                    label=label,
                    version=latest.version,
                )

        except asyncio.CancelledError:
            raise

        except _PromptNotFound:
            # Keep the last known-good local prompt if the row disappeared.
            logger.warning(
                "prompt_swr_refresh_prompt_not_found",
                prompt_key=prompt_key,
                label=label,
            )

        except Exception as exc:
            logger.warning(
                "prompt_swr_refresh_failed",
                prompt_key=prompt_key,
                label=label,
                error_type=type(exc).__name__,
            )


    # -----------------------------------------------------------------
    # Public API: get latest prompt
    # -----------------------------------------------------------------

    async def get_prompt(
        self,
        prompt_key: str,
        label: str = "production",
        variables: Optional[Dict[str, Any]] = None,
    ) -> ManagedPrompt:
        if self._closed:
            raise PromptServiceError(
                "Prompt service is closed."
            )

        self._validate_key(prompt_key)
        self._validate_label(label)

        cache_key = self._cache_key(
            prompt_key,
            label,
        )

        entry = self._get_local_cache(cache_key)

        if entry is not None:
            age = time.monotonic() - entry.fetched_at

            if age >= self.SWR_TTL_SECONDS:
                self._schedule_refresh(
                    prompt_key,
                    label,
                    cache_key,
                )

            prompt = ManagedPrompt(
                key=entry.prompt.key,
                label=entry.prompt.label,
                version=entry.prompt.version,
                system_prompt=entry.prompt.system_prompt,
                user_template=entry.prompt.user_template,
                source="memory_swr",
            )

        else:
            lock = await self._get_key_lock(cache_key)

            async with lock:
                # Double-check after acquiring the lock.
                entry = self._get_local_cache(cache_key)

                if entry is not None:
                    prompt = entry.prompt

                else:
                    prompt = await self._fetch_latest_prompt(
                        prompt_key,
                        label,
                    )

                    self._put_local_cache(
                        cache_key,
                        prompt,
                    )

        if variables is None:
            return prompt

        return self._render_prompt(
            prompt,
            variables,
        )

    # -----------------------------------------------------------------
    # Public API: get exact historical version
    # -----------------------------------------------------------------

    async def get_prompt_version(
        self,
        prompt_key: str,
        version: int,
        label: str = "production",
        variables: Optional[Dict[str, Any]] = None,
    ) -> ManagedPrompt:
        if self._closed:
            raise PromptServiceError(
                "Prompt service is closed."
            )

        self._validate_key(prompt_key)
        self._validate_label(label)

        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version < 1
        ):
            raise PromptServiceError(
                "Invalid prompt version."
            )

        prompt = await self._fetch_exact_version(
            prompt_key,
            label,
            version,
        )

        if variables is None:
            return prompt

        return self._render_prompt(
            prompt,
            variables,
        )

    # -----------------------------------------------------------------
    # Workflow snapshot creation
    # -----------------------------------------------------------------

    async def create_workflow_snapshot(
        self,
        workflow_id: str,
        prompt_keys: Tuple[str, ...],
        label: str = "production",
    ) -> WorkflowPromptSnapshot:
        """
        Fetch all requested prompt versions from one consistent
        PostgreSQL transaction.

        This is intentionally not implemented using independent
        get_prompt() calls.
        """
        if self._closed:
            raise PromptServiceError(
                "Prompt service is closed."
            )

        if (
            not isinstance(workflow_id, str)
            or not workflow_id.strip()
        ):
            raise PromptServiceError(
                "Invalid workflow ID."
            )

        if (
            not isinstance(prompt_keys, tuple)
            or not prompt_keys
        ):
            raise PromptServiceError(
                "prompt_keys must be a non-empty tuple."
            )

        if len(set(prompt_keys)) != len(prompt_keys):
            raise PromptServiceError(
                "Duplicate prompt keys are not allowed."
            )

        self._validate_label(label)

        for key in prompt_keys:
            self._validate_key(key)

        if self._snapshot_fetcher is None:
            raise PromptServiceError(
                "Transactional snapshot fetcher is not configured."
            )

        try:
            rows = await self._snapshot_fetcher(
                prompt_keys,
                label,
            )

            if not isinstance(rows, dict):
                raise PromptServiceError(
                    "Invalid snapshot database response."
                )

            if set(rows) != set(prompt_keys):
                raise PromptServiceError(
                    "Snapshot is incomplete."
                )

            prompts: Dict[str, ManagedPrompt] = {}

            for key in prompt_keys:
                prompt = self._build_prompt(
                    prompt_key=key,
                    label=label,
                    data=rows[key],
                    source="postgres_db",
                )

                # Reject invalid Jinja templates before workflow start.
                self._get_compiled_prompt(prompt)

                prompts[key] = prompt

            snapshot = WorkflowPromptSnapshot(
                workflow_id=workflow_id,
                label=label,
                prompts=MappingProxyType(prompts),
                created_at=time.time(),
            )

            logger.info(
                "workflow_prompt_snapshot_created",
                workflow_id=workflow_id,
                prompt_count=len(prompts),
            )

            return snapshot

        except PromptServiceError:
            raise

        except Exception as exc:
            logger.error(
                "workflow_prompt_snapshot_creation_failed",
                workflow_id=workflow_id,
                error_type=type(exc).__name__,
            )

            raise PromptServiceError(
                "Unable to create a consistent workflow snapshot."
            ) from exc

    # -----------------------------------------------------------------
    # Workflow snapshot restoration
    # -----------------------------------------------------------------

    async def restore_workflow_snapshot(
        self,
        snapshot_data: Dict[str, Any],
    ) -> WorkflowPromptSnapshot:
        """
        Restore exact historical versions.

        Never use latest-version lookup when restoring a workflow.
        """
        if self._closed:
            raise PromptServiceError(
                "Prompt service is closed."
            )

        if not isinstance(snapshot_data, dict):
            raise PromptServiceError(
                "Invalid snapshot data."
            )

        workflow_id = snapshot_data.get("workflow_id")
        label = snapshot_data.get("label")
        versions = snapshot_data.get("versions")
        created_at = snapshot_data.get("created_at", time.time())

        if (
            not isinstance(workflow_id, str)
            or not workflow_id.strip()
        ):
            raise PromptServiceError(
                "Invalid workflow ID."
            )

        self._validate_label(label)

        if not isinstance(versions, dict) or not versions:
            raise PromptServiceError(
                "Invalid snapshot versions."
            )

        for key, version in versions.items():
            self._validate_key(key)

            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version < 1
            ):
                raise PromptServiceError(
                    f"Invalid pinned version for '{key}'."
                )

        results = await asyncio.gather(
            *(
                self.get_prompt_version(
                    prompt_key=key,
                    version=version,
                    label=label,
                )
                for key, version in versions.items()
            ),
            return_exceptions=True,
        )

        prompts: Dict[str, ManagedPrompt] = {}

        for (key, version), result in zip(
            versions.items(),
            results,
        ):
            if isinstance(result, asyncio.CancelledError):
                raise result

            if isinstance(result, BaseException):
                raise PromptServiceError(
                    f"Unable to restore '{key}' at version {version}."
                ) from result

            prompts[key] = result

        return WorkflowPromptSnapshot(
            workflow_id=workflow_id,
            label=label,
            prompts=MappingProxyType(prompts),
            created_at=float(created_at),
        )

    # -----------------------------------------------------------------
    # Admin publishing notification
    # -----------------------------------------------------------------

    async def publish_admin_update(
        self,
        prompt_key: str,
        new_version: int,
        label: str = "production",
    ) -> None:
        """
        Call only after the PostgreSQL publication transaction commits.

        Redis is updated atomically:
            1. Minimum published version.
            2. Shared latest cache invalidation.
            3. Pub/Sub notification.

        PostgreSQL remains the authoritative source of truth.
        """
        if self._closed:
            raise PromptServiceError(
                "Prompt service is closed."
            )

        self._validate_key(prompt_key)
        self._validate_label(label)

        if (
            isinstance(new_version, bool)
            or not isinstance(new_version, int)
            or new_version < 1
        ):
            raise PromptServiceError(
                "Invalid published version."
            )

        cache_key = self._cache_key(
            prompt_key,
            label,
        )

        minimum_key = self._minimum_version_key(
            prompt_key,
            label,
        )

        payload = json.dumps(
            {
                "prompt_key": prompt_key,
                "label": label,
                "version": new_version,
            },
            separators=(",", ":"),
        )

        try:
            await self._redis.eval(
                self._PUBLISH_UPDATE_SCRIPT,
                2,
                minimum_key,
                cache_key,
                new_version,
                PROMPT_INVALIDATION_CHANNEL,
                payload,
            )

            # Invalidate this process immediately.
            self._local_cache.pop(cache_key, None)

            logger.info(
                "prompt_update_published",
                prompt_key=prompt_key,
                label=label,
                version=new_version,
            )

        except Exception as exc:
            logger.error(
                "prompt_update_notification_failed",
                prompt_key=prompt_key,
                label=label,
                version=new_version,
                error_type=type(exc).__name__,
            )

            raise PromptServiceError(
                "Database publication may have succeeded, "
                "but Redis notification failed. "
                "The publication must be reconciled."
            ) from exc

    # -----------------------------------------------------------------
    # Redis invalidation listener
    # -----------------------------------------------------------------

    async def listen_for_invalidation_broadcasts(self) -> None:
        """
        Run once per application worker.

        Pub/Sub improves propagation speed.
        SWR polling recovers from missed messages.
        """
        while not self._closed:
            pubsub = None

            try:
                pubsub = self._redis.pubsub()

                await pubsub.subscribe(
                    PROMPT_INVALIDATION_CHANNEL
                )

                logger.info(
                    "prompt_invalidation_listener_started"
                )

                async for message in pubsub.listen():
                    if self._closed:
                        break

                    if message.get("type") != "message":
                        continue

                    try:
                        raw_data = message.get("data")

                        if isinstance(raw_data, bytes):
                            raw_data = raw_data.decode("utf-8")

                        data = json.loads(raw_data)

                        prompt_key = data["prompt_key"]
                        label = data["label"]
                        version = data["version"]

                        self._validate_key(prompt_key)
                        self._validate_label(label)

                        if (
                            isinstance(version, bool)
                            or not isinstance(version, int)
                            or version < 1
                        ):
                            raise ValueError(
                                "Invalid invalidation version."
                            )

                        cache_key = self._cache_key(
                            prompt_key,
                            label,
                        )

                        entry = self._local_cache.get(cache_key)

                        # Ignore duplicate or older events.
                        if (
                            entry is not None
                            and entry.prompt.version >= version
                        ):
                            continue

                        self._local_cache.pop(
                            cache_key,
                            None,
                        )

                        logger.info(
                            "local_prompt_cache_invalidated",
                            prompt_key=prompt_key,
                            label=label,
                            version=version,
                        )

                    except (
                        ValueError,
                        KeyError,
                        TypeError,
                        json.JSONDecodeError,
                        PromptServiceError,
                    ):
                        logger.warning(
                            "invalid_prompt_invalidation_message"
                        )

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                if not self._closed:
                    logger.warning(
                        "prompt_invalidation_listener_failed",
                        error_type=type(exc).__name__,
                    )

                    await asyncio.sleep(2)

            finally:
                if pubsub is not None:
                    try:
                        await pubsub.unsubscribe(
                            PROMPT_INVALIDATION_CHANNEL
                        )
                    except Exception:
                        pass

                    try:
                        await pubsub.aclose()
                    except Exception:
                        pass

    # -----------------------------------------------------------------
    # Lifecycle
    # -----------------------------------------------------------------

    async def close(self) -> None:
        """
        Stop background tasks and release local resources.

        Redis client ownership belongs to the application.
        """
        if self._closed:
            return

        self._closed = True

        tasks = list(self._background_tasks)

        for task in tasks:
            task.cancel()

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self._background_tasks.clear()
        self._refresh_tasks.clear()

        self._local_cache.clear()
        self._compiled_cache.clear()
        self._key_locks.clear()
