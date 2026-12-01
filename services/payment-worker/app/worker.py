"""Worker asíncrono de pagos con Redis Streams, Consumer Groups, DLQ y MinIO S3."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import socket
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import redis
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("payment-worker")

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://cloudcommerce:cloudcommerce_demo_pass@postgres:5432/cloudcommerce",
)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_NAME = os.getenv("ORDERS_STREAM_NAME", "orders:stream")
CONSUMER_GROUP = os.getenv("ORDERS_CONSUMER_GROUP", "payment-workers")
DLQ_STREAM = os.getenv("ORDERS_DLQ_STREAM", "orders:dlq")
CONSUMER_NAME = os.getenv("HOSTNAME", socket.gethostname())
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "30000"))

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "cloudcommerce")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "cloudcommerce_minio_demo")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "cloudcommerce-lake")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))

PAYMENTS_PROCESSED = Counter(
    "payment_worker_orders_processed_total",
    "Total de pedidos procesados por el worker",
    ["status", "payment_method"],
)
PAYMENT_DURATION = Histogram(
    "payment_worker_processing_seconds",
    "Duración del procesamiento de pago por pedido",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)
PAYMENT_RETRIES = Counter(
    "payment_worker_retries_total",
    "Total de reintentos de procesamiento de eventos",
)
PAYMENT_DLQ_TOTAL = Counter(
    "payment_worker_dlq_messages_total",
    "Total de eventos enviados a la Dead Letter Queue",
)
PAYMENT_CLAIMED_TOTAL = Counter(
    "payment_worker_autoclaimed_total",
    "Total de mensajes huérfanos recuperados vía XAUTOCLAIM",
)
STREAM_LENGTH_GAUGE = Gauge(
    "payment_worker_stream_length",
    "Longitud actual del stream principal de pedidos",
)
STREAM_PENDING_GAUGE = Gauge(
    "payment_worker_stream_pending",
    "Mensajes pendientes de ACK en el consumer group",
)
DLQ_LENGTH_GAUGE = Gauge(
    "payment_worker_dlq_length",
    "Longitud actual del stream Dead Letter Queue",
)

_stop_event = threading.Event()
_db_pool: Any = None
_s3_client: Any = None


def log_json(event: str, **fields: Any) -> None:
    payload = {"service": "payment-worker", "consumer": CONSUMER_NAME, "event": event, **fields}
    logger.info(json.dumps(payload, default=str, ensure_ascii=False))


def get_db_pool() -> Any:
    global _db_pool
    if _db_pool is None:
        from psycopg_pool import ConnectionPool

        _db_pool = ConnectionPool(conninfo=DATABASE_URL, min_size=1, max_size=5, open=True)
    return _db_pool


def get_s3_client() -> Any:
    global _s3_client
    if _s3_client is None:
        import boto3
        from botocore.client import Config

        _s3_client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            config=Config(signature_version="s3v4", connect_timeout=3, read_timeout=5),
            region_name="us-east-1",
        )
    return _s3_client


def ensure_bucket_exists(s3: Any | None = None) -> None:
    """Garantiza que el bucket de lago de datos exista en MinIO."""
    client = s3 or get_s3_client()
    try:
        client.head_bucket(Bucket=MINIO_BUCKET)
    except Exception:
        client.create_bucket(Bucket=MINIO_BUCKET)
        log_json("minio_bucket_created", bucket=MINIO_BUCKET)


def ensure_consumer_group(r: redis.Redis) -> None:
    """Crea el stream y el consumer group de forma idempotente."""
    try:
        r.xgroup_create(name=STREAM_NAME, groupname=CONSUMER_GROUP, id="0", mkstream=True)
        log_json("consumer_group_created", stream=STREAM_NAME, group=CONSUMER_GROUP)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def evaluate_payment(event: dict[str, Any]) -> tuple[str, str | None]:
    """Evalúa un pedido sintético con reglas deterministas y tasa controlada de rechazo."""
    amount = float(event.get("total_amount", 0))
    if amount <= 0:
        return "REJECTED", "INVALID_AMOUNT"
    if amount > 50000:
        return "REJECTED", "AMOUNT_LIMIT_EXCEEDED"
    if random.random() < 0.05:
        return "REJECTED", "GATEWAY_DECLINED"
    return "APPROVED", None


def upload_event_to_object_storage(record: dict[str, Any], s3: Any | None = None) -> str:
    """Almacena cada evento procesado como objeto inmutable en MinIO (sin contención RWX)."""
    client = s3 or get_s3_client()
    now = datetime.now(timezone.utc)
    date_partition = now.strftime("%Y-%m-%d")
    object_key = f"raw/dt={date_partition}/{CONSUMER_NAME}-{int(now.timestamp() * 1000)}-{uuid.uuid4().hex[:8]}.json"
    body = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
    client.put_object(
        Bucket=MINIO_BUCKET,
        Key=object_key,
        Body=body,
        ContentType="application/x-ndjson",
    )
    return object_key


def process_order_event(event: dict[str, Any]) -> str:
    """Procesa un pedido de manera idempotente en PostgreSQL y publica el evento en MinIO."""
    start = time.perf_counter()
    order_id = event["order_id"]
    payment_method = event.get("payment_method", "CARD")

    # Simulación controlada de latencia de validación de pago (20-80 ms)
    time.sleep(random.uniform(0.02, 0.08))
    final_status, reason = evaluate_payment(event)

    pool = get_db_pool()
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE orders
                SET status = %s,
                    error_reason = %s,
                    updated_at = NOW()
                WHERE id = %s AND status = 'PENDING'
                RETURNING id
                """,
                (final_status, reason, order_id),
            )
            updated = cur.fetchone()
        conn.commit()

    elapsed = time.perf_counter() - start
    PAYMENT_DURATION.observe(elapsed)
    PAYMENTS_PROCESSED.labels(status=final_status, payment_method=payment_method).inc()

    if updated is not None:
        event_record = {
            "order_id": order_id,
            "customer_id": event.get("customer_id"),
            "product_sku": event.get("product_sku"),
            "quantity": int(event.get("quantity", 1)),
            "unit_price": float(event.get("unit_price", 0)),
            "total_amount": float(event.get("total_amount", 0)),
            "payment_method": payment_method,
            "status": final_status,
            "error_reason": reason,
            "request_id": event.get("request_id"),
            "worker_id": CONSUMER_NAME,
            "processing_ms": round(elapsed * 1000, 2),
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }
        object_key = upload_event_to_object_storage(event_record)
        log_json(
            "order_processed",
            order_id=order_id,
            status=final_status,
            processing_ms=event_record["processing_ms"],
            s3_key=object_key,
        )
    return final_status


def handle_message(r: redis.Redis, message_id: str, fields: dict[str, Any]) -> None:
    """Procesa un mensaje del stream, hace XACK o enruta a DLQ tras superar MAX_RETRIES."""
    retries = int(fields.get("_retries", "0"))
    try:
        process_order_event(fields)
        r.xack(STREAM_NAME, CONSUMER_GROUP, message_id)
    except Exception as exc:
        log_json(
            "order_processing_failed",
            message_id=message_id,
            order_id=fields.get("order_id"),
            retries=retries,
            error=str(exc),
        )
        if retries + 1 >= MAX_RETRIES:
            dlq_payload = {
                **fields,
                "_original_message_id": message_id,
                "_error": str(exc),
                "_failed_at": datetime.now(timezone.utc).isoformat(),
            }
            r.xadd(DLQ_STREAM, dlq_payload, maxlen=10000, approximate=True)
            r.xack(STREAM_NAME, CONSUMER_GROUP, message_id)
            PAYMENT_DLQ_TOTAL.inc()
            log_json("order_sent_to_dlq", message_id=message_id, order_id=fields.get("order_id"))
        else:
            retry_payload = {**fields, "_retries": str(retries + 1)}
            r.xadd(STREAM_NAME, retry_payload)
            r.xack(STREAM_NAME, CONSUMER_GROUP, message_id)
            PAYMENT_RETRIES.inc()


def update_queue_metrics(r: redis.Redis) -> None:
    """Actualiza gauges de profundidad de stream, mensajes pendientes y DLQ."""
    try:
        STREAM_LENGTH_GAUGE.set(r.xlen(STREAM_NAME))
        DLQ_LENGTH_GAUGE.set(r.xlen(DLQ_STREAM))
        pending_info = r.xpending(STREAM_NAME, CONSUMER_GROUP)
        if isinstance(pending_info, dict):
            STREAM_PENDING_GAUGE.set(int(pending_info.get("pending", 0)))
    except Exception:
        pass


def reclaim_orphaned_messages(r: redis.Redis) -> None:
    """Reclama mensajes pendientes de workers caídos mediante XAUTOCLAIM."""
    try:
        result = r.xautoclaim(
            name=STREAM_NAME,
            groupname=CONSUMER_GROUP,
            consumername=CONSUMER_NAME,
            min_idle_time=CLAIM_IDLE_MS,
            start_id="0-0",
            count=10,
        )
        claimed_entries = result[1] if isinstance(result, (list, tuple)) and len(result) > 1 else []
        for msg_id, fields in claimed_entries:
            PAYMENT_CLAIMED_TOTAL.inc()
            log_json("message_autoclaimed", message_id=msg_id, order_id=fields.get("order_id"))
            handle_message(r, msg_id, fields)
    except Exception as exc:
        log_json("autoclaim_warning", error=str(exc))


class _HealthMetricsHandler(BaseHTTPRequestHandler):
    """Expone /healthz, /readyz y /metrics para Kubernetes y Prometheus."""

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            self._send(200, b'{"status":"ok","service":"payment-worker"}', "application/json")
        elif self.path == "/readyz":
            try:
                r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
                r.ping()
                with get_db_pool().connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT 1")
                get_s3_client().head_bucket(Bucket=MINIO_BUCKET)
                self._send(200, b'{"status":"ready"}', "application/json")
            except Exception as exc:
                body = json.dumps({"status": "not_ready", "error": str(exc)}).encode("utf-8")
                self._send(503, body, "application/json")
        elif self.path == "/metrics":
            self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
        else:
            self._send(404, b'{"detail":"not found"}', "application/json")

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


def _start_http_server() -> HTTPServer:
    server = HTTPServer(("0.0.0.0", METRICS_PORT), _HealthMetricsHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def run_worker_loop() -> None:
    """Bucle principal del consumidor sobre Redis Streams."""
    server = _start_http_server()
    r = redis.Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=5,
    )

    # Inicialización con reintento suave mientras MinIO y Redis terminan de iniciar
    while not _stop_event.is_set():
        try:
            ensure_consumer_group(r)
            ensure_bucket_exists()
            break
        except Exception as exc:
            log_json("startup_dependency_wait", error=str(exc))
            time.sleep(2)

    last_maintenance = 0.0
    while not _stop_event.is_set():
        try:
            now = time.monotonic()
            if now - last_maintenance >= 10.0:
                reclaim_orphaned_messages(r)
                update_queue_metrics(r)
                last_maintenance = now

            entries = r.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=5,
                block=2000,
            )
            if not entries:
                continue

            for _, messages in entries:
                for msg_id, fields in messages:
                    if _stop_event.is_set():
                        break
                    handle_message(r, msg_id, fields)
        except redis.RedisError as exc:
            log_json("redis_error", error=str(exc))
            time.sleep(2)
        except Exception as exc:
            log_json("worker_loop_error", error=str(exc))
            time.sleep(1)

    log_json("worker_shutdown_clean")
    server.shutdown()
    if _db_pool is not None:
        _db_pool.close()


def _handle_sigterm(signum: int, frame: object) -> None:
    log_json("signal_received", signal=signum)
    _stop_event.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)
    run_worker_loop()
