"""Capa de acceso a PostgreSQL con connection pooling para orders-api."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import psycopg
from psycopg.rows import dict_row

from app.config import settings

CREATE_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE NOT NULL,
    customer_id VARCHAR(64) NOT NULL,
    product_sku VARCHAR(64) NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount > 0),
    payment_method VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_reason TEXT,
    request_id VARCHAR(64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status);
"""

_pool: Any = None


def init_pool() -> Any:
    """Inicializa el pool de conexiones de forma perezosa."""
    global _pool
    if _pool is None:
        from psycopg_pool import ConnectionPool

        _pool = ConnectionPool(
            conninfo=settings.database_url,
            min_size=settings.db_pool_min_size,
            max_size=settings.db_pool_max_size,
            kwargs={"row_factory": dict_row},
            open=True,
        )
    return _pool


def close_pool() -> None:
    """Cierra el pool de conexiones de forma ordenada al detener el servicio."""
    global _pool
    if _pool is not None:
        _pool.close()
        _pool = None


def init_db() -> None:
    """Crea la tabla e índices necesarios si aún no existen."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_SCHEMA_SQL)
        conn.commit()


@contextmanager
def get_connection() -> Iterator[psycopg.Connection[Any]]:
    """Entrega una conexión del pool con filas tipo diccionario."""
    pool = init_pool()
    with pool.connection() as conn:
        yield conn
