


"""Centralized configuration for the Event Bus package."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class EventBusSettings(BaseSettings):
    """Runtime settings for Event Bus workers and processing."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="EVENT_BUS_",
        extra="ignore",
        case_sensitive=False,
        frozen=True,
    )

    # Topology
    default_shard_count: int = Field(
        default=16,
        ge=1,
        le=256,
    )

    # Worker concurrency
    publisher_workers: int = Field(
        default=2,
        ge=1,
    )
    consumer_workers: int = Field(
        default=4,
        ge=1,
    )
    recovery_workers: int = Field(
        default=1,
        ge=1,
    )

    # Processing
    batch_size: int = Field(
        default=100,
        ge=1,
        le=10000,
    )
    lease_seconds: int = Field(
        default=30,
        ge=1,
    )
    max_attempts: int = Field(
        default=5,
        ge=1,
    )
    poll_interval_seconds: float = Field(
        default=1.0,
        gt=0,
        le=3600,
    )

    # Archiving
    archive_batch_size: int = Field(
        default=100,
        ge=1,
        le=10000,
    )
     # Worker concurrency
    publisher_workers: int = Field(
        default=2,
        ge=1,
    )
    consumer_workers: int = Field(
        default=4,
        ge=1,
    )
    recovery_workers: int = Field(
        default=1,
        ge=1,
    )
    bridge_workers: int = Field(
        default=1,
        ge=1,
    )

    # Bridge
    bridge_batch_size: int = Field(
        default=50,
        ge=1,
        le=1000,
    )
    bridge_max_events_per_order: int = Field(
        default=100,
        ge=1,
        le=1000,
    )
    bridge_poll_interval_seconds: float = Field(
        default=0.5,
        gt=0,
        le=3600,
    )


@lru_cache(maxsize=1)
def get_event_settings() -> EventBusSettings:
    """Return the cached immutable Event Bus settings."""

    return EventBusSettings()
