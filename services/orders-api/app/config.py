"""Configuración centralizada de orders-api mediante variables de entorno."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    service_name: str = os.getenv("SERVICE_NAME", "orders-api")
    app_env: str = os.getenv("APP_ENV", "production")
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://cloudcommerce:cloudcommerce_demo_pass@postgres:5432/cloudcommerce",
    )
    db_pool_min_size: int = int(os.getenv("DB_POOL_MIN_SIZE", "2"))
    db_pool_max_size: int = int(os.getenv("DB_POOL_MAX_SIZE", "10"))
    redis_url: str = os.getenv("REDIS_URL", "redis://redis:6379/0")
    orders_stream: str = os.getenv("ORDERS_STREAM_NAME", "orders:stream")
    stream_maxlen: int = int(os.getenv("ORDERS_STREAM_MAXLEN", "50000"))


settings = Settings()
