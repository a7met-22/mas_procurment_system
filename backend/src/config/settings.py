from functools import lru_cache
from pydantic import Field, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict


class SystemSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Application & HQ Coordinates
    app_env: str = Field(default="development")
    app_port: int = Field(default=8000)
    log_level: str = Field(default="INFO")
    hq_latitude: float = Field(...)
    hq_longitude: float = Field(...)

    # PostgreSQL
    db_user: str
    db_password: str
    db_name: str
    db_host: str = Field(default="postgres_db")
    db_port: int = Field(default=5432)

    # Redis
    redis_host: str = Field(default="redis_broker")
    redis_port: int = Field(default=6379)
    redis_password: str

    # AI Providers
    groq_api_key: str
    google_api_key: str
    llm_primary_model: str = Field(default="llama-3.3-70b-versatile")
    stt_model: str = Field(default="whisper-large-v3")
    vision_model: str = Field(default="gemini-1.5-flash")

    # External RAG Service
    rag_api_url: str
    rag_api_token: str

    # Telegram
    telegram_bot_token: str

    # Initial Thresholds
    default_po_threshold_amount: float = Field(default=5000.0)
    default_tax_invoice_threshold_amount: float = Field(default=1300.0)
    default_odometer_tolerance_percent: float = Field(default=10.0)

    # Timeouts & Circuit Breaker
    default_driver_timeout_seconds: int = Field(default=300)
    default_approval_timeout_seconds: int = Field(default=600)
    circuit_breaker_max_retries: int = Field(default=3)
    circuit_breaker_retry_delay_seconds: int = Field(default=5)

    circuit_breaker_failure_threshold: int = Field(default=3)
    circuit_breaker_max_wait_seconds: int = Field(default=10)

    circuit_breaker_max_attempts: int = Field(default=3)
    circuit_breaker_base_delay_seconds: float = Field(default=5.0)
    circuit_breaker_max_delay_seconds: float = Field(default=10.0)

    circuit_breaker_failure_threshold: int = Field(default=3) 
    circuit_breaker_failure_window_seconds: int = Field(default=60)
    circuit_breaker_recovery_timeout_seconds: int = Field(default=30)
    circuit_breaker_overall_timeout_seconds: float = Field(default=15.0)
    circuit_breaker_max_wait_seconds: float = Field(default=10.0)


    @computed_field
    @property
    def async_database_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )

    @computed_field
    @property
    def sync_database_url(self) -> str:
        return (
            f"postgresql://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )

    @computed_field
    @property
    def redis_url(self) -> str:
        return f"redis://:{self.redis_password}@{self.redis_host}:{self.redis_port}/0"


@lru_cache()
def get_settings() -> SystemSettings:
    return SystemSettings()
