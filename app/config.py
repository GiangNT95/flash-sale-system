from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://flashsale:flashsale@localhost:5433/flashsale"
    redis_url: str = "redis://localhost:6379/0"
    # Empty means the same instance as redis_url.
    cache_redis_url: str = ""
    kafka_bootstrap_servers: str = "localhost:29092"
    payment_decline_rate: float = 0.10
    payment_timeout_rate: float = 0.20
    payment_latency_ms: int = 100
    payment_timeout_ms: int = 300
    # Expiry: from the payment start (or a failed outbox row), and for events never started.
    order_pending_timeout_s: int = 600
    order_queue_timeout_s: int = 10_800
    # Honour X-Simulate-Payment (spec §7).
    demo_mode: bool = False
    # Tolerance of the order transaction's sale-start backstop against the DB clock (spec §9).
    sale_clock_skew_ms: int = 500
    # Longer than the 2 s DB step, so no reservation is in flight when a sync reads the DB.
    sync_wait_s: float = 3.0
    # Empty means every admin request is refused.
    admin_api_key: str = ""
    db_pool_size: int = 10
    db_max_overflow: int = 10
    # Waiting longer than this for a connection is 503 SERVICE_UNAVAILABLE (spec §4, Order Status).
    db_pool_timeout_s: float = 1.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
