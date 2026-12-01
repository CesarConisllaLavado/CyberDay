"""API REST de recepción, idempotencia y consulta de pedidos (CloudCommerce)."""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any, Literal

import redis
from fastapi import FastAPI, Header, HTTPException, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from app.config import settings
from app.db import close_pool, get_connection, init_db

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("orders-api")


def log_json(event: str, **fields: Any) -> None:
    payload = {"service": settings.service_name, "event": event, **fields}
    logger.info(json.dumps(payload, default=str, ensure_ascii=False))


REQUEST_COUNT = Counter(
    "orders_api_http_requests_total",
    "Total de solicitudes HTTP recibidas por orders-api",
    ["method", "path", "status_code"],
)
REQUEST_LATENCY = Histogram(
    "orders_api_http_request_duration_seconds",
    "Latencia de solicitudes HTTP en orders-api",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
ORDERS_CREATED = Counter(
    "orders_api_orders_created_total",
    "Total de pedidos nuevos aceptados y publicados en Redis Streams",
    ["payment_method"],
)
ORDERS_DUPLICATED = Counter(
    "orders_api_orders_idempotent_hits_total",
    "Total de reintentos resueltos por idempotencia",
)
ORDERS_AMOUNT_TOTAL = Counter(
    "orders_api_order_amount_total",
    "Monto acumulado de pedidos recibidos",
    ["payment_method"],
)

_redis_client: redis.Redis | None = None


def get_redis_client() -> redis.Redis:
    """Retorna un cliente Redis con connection pool reutilizable."""
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=3,
            max_connections=32,
        )
    return _redis_client


class OrderCreate(BaseModel):
    """Contrato de entrada para crear un pedido sintético."""

    idempotency_key: str = Field(..., min_length=4, max_length=128)
    customer_id: str = Field(..., min_length=2, max_length=64)
    product_sku: str = Field(..., min_length=2, max_length=64)
    quantity: int = Field(..., ge=1, le=100)
    unit_price: Decimal = Field(..., gt=0, max_digits=12, decimal_places=2)
    payment_method: Literal["CARD", "YAPE_PLIN", "TRANSFER"] = "CARD"


class OrderResponse(BaseModel):
    """Contrato de salida de un pedido."""

    id: str
    idempotency_key: str
    customer_id: str
    product_sku: str
    quantity: int
    unit_price: float
    total_amount: float
    payment_method: str
    status: str
    error_reason: str | None = None
    request_id: str | None = None
    duplicate: bool = False


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Inicializa esquema al arrancar y libera recursos al detener."""
    if os.getenv("APP_ENV") != "test":
        try:
            init_db()
            log_json("startup_db_ready")
        except Exception as exc:
            log_json("startup_db_deferred", error=str(exc))
    yield
    if os.getenv("APP_ENV") != "test":
        close_pool()


app = FastAPI(
    title="CloudCommerce Orders API",
    version="2.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def observability_middleware(request: Request, call_next):
    """Registra métricas Prometheus y propaga X-Request-ID en todas las rutas."""
    if request.url.path == "/metrics":
        return await call_next(request)

    req_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = req_id

    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start

    route = request.scope.get("route")
    path_label = route.path if route else request.url.path

    REQUEST_COUNT.labels(
        method=request.method,
        path=path_label,
        status_code=str(response.status_code),
    ).inc()
    REQUEST_LATENCY.labels(method=request.method, path=path_label).observe(elapsed)
    response.headers["X-Request-ID"] = req_id
    return response


@app.get("/healthz")
def healthz() -> dict[str, str]:
    """Liveness probe: confirma que el proceso HTTP está activo."""
    return {"status": "ok", "service": settings.service_name, "version": "2.0.0"}


@app.get("/readyz")
def readyz() -> dict[str, str]:
    """Readiness probe: verifica conectividad real con PostgreSQL y Redis."""
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        r = get_redis_client()
        r.ping()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Dependencia no disponible: {exc}",
        ) from exc
    return {"status": "ready"}


@app.get("/metrics")
def metrics() -> Response:
    """Expone métricas en formato Prometheus."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


def _serialize_order(row: dict[str, Any], duplicate: bool = False) -> OrderResponse:
    return OrderResponse(
        id=str(row["id"]),
        idempotency_key=row["idempotency_key"],
        customer_id=row["customer_id"],
        product_sku=row["product_sku"],
        quantity=row["quantity"],
        unit_price=float(row["unit_price"]),
        total_amount=float(row["total_amount"]),
        payment_method=row["payment_method"],
        status=row["status"],
        error_reason=row.get("error_reason"),
        request_id=row.get("request_id"),
        duplicate=duplicate,
    )


@app.post(
    "/api/v1/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def create_order(
    payload: OrderCreate,
    request: Request,
    x_request_id: str | None = Header(default=None),
) -> OrderResponse:
    """Recibe un pedido, aplica idempotencia atómica y lo publica en Redis Streams."""
    total_amount = (payload.unit_price * payload.quantity).quantize(Decimal("0.01"))
    new_id = str(uuid.uuid4())
    req_id = x_request_id or getattr(request.state, "request_id", None) or str(uuid.uuid4())

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO orders (
                        id, idempotency_key, customer_id, product_sku,
                        quantity, unit_price, total_amount, payment_method, status, request_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING id, idempotency_key, customer_id, product_sku,
                              quantity, unit_price, total_amount, payment_method,
                              status, error_reason, request_id
                    """,
                    (
                        new_id,
                        payload.idempotency_key,
                        payload.customer_id,
                        payload.product_sku,
                        payload.quantity,
                        payload.unit_price,
                        total_amount,
                        payload.payment_method,
                        req_id,
                    ),
                )
                inserted = cur.fetchone()
                if inserted is None:
                    cur.execute(
                        """
                        SELECT id, idempotency_key, customer_id, product_sku,
                               quantity, unit_price, total_amount, payment_method,
                               status, error_reason, request_id
                        FROM orders
                        WHERE idempotency_key = %s
                        """,
                        (payload.idempotency_key,),
                    )
                    existing = cur.fetchone()
                    if existing is None:
                        raise HTTPException(
                            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                            detail="Error inesperado al resolver idempotencia",
                        )
                    conn.commit()
                    ORDERS_DUPLICATED.inc()
                    log_json(
                        "order_idempotent_hit",
                        request_id=req_id,
                        order_id=str(existing["id"]),
                        idempotency_key=payload.idempotency_key,
                    )
                    return _serialize_order(existing, duplicate=True)
            conn.commit()
    except HTTPException:
        raise
    except Exception as exc:
        log_json("order_db_error", request_id=req_id, error=str(exc))
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="No se pudo persistir el pedido en PostgreSQL",
        ) from exc

    stream_event = {
        "order_id": str(inserted["id"]),
        "idempotency_key": inserted["idempotency_key"],
        "customer_id": inserted["customer_id"],
        "product_sku": inserted["product_sku"],
        "quantity": str(inserted["quantity"]),
        "unit_price": str(inserted["unit_price"]),
        "total_amount": str(inserted["total_amount"]),
        "payment_method": inserted["payment_method"],
        "request_id": req_id,
    }

    try:
        r = get_redis_client()
        r.xadd(
            settings.orders_stream,
            stream_event,
            maxlen=settings.stream_maxlen,
            approximate=True,
        )
    except Exception as exc:
        # Compensación: revertir INSERT si falló la publicación en Redis Streams
        log_json("order_stream_publish_error", request_id=req_id, order_id=new_id, error=str(exc))
        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM orders WHERE id = %s AND status = 'PENDING'",
                        (inserted["id"],),
                    )
                conn.commit()
        except Exception as rollback_exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Fallo al publicar en Redis Streams; pedido requiere conciliación",
            ) from rollback_exc
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"No se pudo publicar el pedido en Redis Streams: {exc}",
        ) from exc

    ORDERS_CREATED.labels(payment_method=payload.payment_method).inc()
    ORDERS_AMOUNT_TOTAL.labels(payment_method=payload.payment_method).inc(float(total_amount))
    log_json(
        "order_accepted",
        request_id=req_id,
        order_id=str(inserted["id"]),
        total_amount=float(total_amount),
        payment_method=payload.payment_method,
    )
    return _serialize_order(inserted, duplicate=False)


@app.get("/api/v1/orders/{order_id}", response_model=OrderResponse)
def get_order(order_id: str) -> OrderResponse:
    """Consulta el estado actual de un pedido por UUID."""
    try:
        parsed_id = str(uuid.UUID(order_id))
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="order_id debe ser un UUID válido",
        ) from exc

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, idempotency_key, customer_id, product_sku,
                       quantity, unit_price, total_amount, payment_method,
                       status, error_reason, request_id
                FROM orders
                WHERE id = %s
                """,
                (parsed_id,),
            )
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pedido no encontrado")
    return _serialize_order(row, duplicate=False)


@app.get("/api/v1/orders")
def list_orders(limit: int = 20, status_filter: str | None = None) -> dict[str, Any]:
    """Lista los últimos pedidos registrados, con filtro opcional por estado."""
    safe_limit = max(1, min(limit, 100))
    with get_connection() as conn:
        with conn.cursor() as cur:
            if status_filter:
                cur.execute(
                    """
                    SELECT id, idempotency_key, customer_id, product_sku,
                           quantity, unit_price, total_amount, payment_method,
                           status, error_reason, request_id
                    FROM orders
                    WHERE status = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (status_filter.upper(), safe_limit),
                )
            else:
                cur.execute(
                    """
                    SELECT id, idempotency_key, customer_id, product_sku,
                           quantity, unit_price, total_amount, payment_method,
                           status, error_reason, request_id
                    FROM orders
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (safe_limit,),
                )
            rows = cur.fetchall()
    return {
        "count": len(rows),
        "items": [_serialize_order(r).model_dump() for r in rows],
    }


@app.get("/api/v1/stats")
def get_stats() -> dict[str, Any]:
    """Devuelve resumen agregado rápido desde PostgreSQL para verificación en vivo."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, COUNT(*) AS count, COALESCE(SUM(total_amount), 0) AS revenue
                FROM orders
                GROUP BY status
                ORDER BY count DESC
                """
            )
            rows = cur.fetchall()
    return {
        "by_status": [
            {"status": r["status"], "count": int(r["count"]), "revenue": float(r["revenue"])}
            for r in rows
        ]
    }
