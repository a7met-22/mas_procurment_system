from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class EventBusSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="EVENT_BUS_",
        extra="ignore",
        case_sensitive=False,
        frozen=True,
    )

    default_shard_count: int = Field(default=16, ge=1, le=256)

    publisher_workers: int = Field(default=2, ge=1)
    consumer_workers: int = Field(default=4, ge=1)
    recovery_workers: int = Field(default=1, ge=1)
    bridge_workers: int = Field(default=1, ge=1)

    batch_size: int = Field(default=100, ge=1, le=10000)
    lease_seconds: int = Field(default=30, ge=1)
    max_attempts: int = Field(default=5, ge=1)
    poll_interval_seconds: float = Field(default=1.0, gt=0, le=3600)

    bridge_batch_size: int = Field(default=50, ge=1, le=1000)
    bridge_max_events_per_order: int = Field(default=100, ge=1, le=1000)
    bridge_poll_interval_seconds: float = Field(
        default=0.5,
        gt=0,
        le=3600,
    )

    archive_batch_size: int = Field(default=100, ge=1, le=10000)
    # Temporary Redis-side duplicate suppression for uncertain publish outcomes.
    redis_publish_dedupe_ttl_seconds: int = Field(
        default=604800,
        ge=60,
        le=2592000,
    )

    # Runtime supervision settings.
    runtime_max_restart_attempts: int = Field(default=5, ge=0)
    runtime_restart_base_delay_seconds: float = Field(
        default=1.0,
        gt=0,
        le=3600,
    )
    runtime_restart_max_delay_seconds: float = Field(
        default=30.0,
        gt=0,
        le=3600,
    )
    runtime_restart_jitter_ratio: float = Field(
        default=0.2,
        ge=0,
        le=1,
    )
    runtime_stable_after_seconds: float = Field(
        default=300.0,
        gt=0,
        le=86400,
    )
    runtime_shutdown_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=3600,
    )


@lru_cache(maxsize=1)
def get_event_settings() -> EventBusSettings:
    return EventBusSettings()