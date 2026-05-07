from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="IMS_", env_file=".env", extra="ignore")

    # "full" = Postgres + MongoDB + Redis + InfluxDB + Kafka (Docker Compose)
    # "lite" = SQLite + fakeredis + in-memory mongo + no-op Influx + no Kafka
    mode: Literal["full", "lite"] = "full"

    postgres_dsn: str = "postgresql+asyncpg://ims:ims@localhost:5432/ims"
    sqlite_dsn: str = "sqlite+aiosqlite:///./ims-lite.db"
    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "ims"
    redis_url: str = "redis://localhost:6379/0"

    influx_url: str = "http://localhost:8086"
    influx_token: str = "ims-dev-token"
    influx_org: str = "ims"
    influx_bucket: str = "signals"

    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "signals.raw"
    kafka_group_id: str = "ims-processor"

    ingest_queue_max: int = Field(default=20_000, ge=1)
    rate_limit_per_sec: int = Field(default=15_000, ge=1)
    rate_limit_burst: int = Field(default=20_000, ge=1)

    debounce_window_sec: int = Field(default=10, ge=1)
    debounce_threshold: int = Field(default=100, ge=1)

    consumer_workers: int = Field(default=8, ge=1)

    metrics_interval_sec: int = Field(default=5, ge=1)


@lru_cache
def get_settings() -> Settings:
    return Settings()
