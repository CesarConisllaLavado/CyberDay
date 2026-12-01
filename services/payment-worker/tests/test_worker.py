"""Pruebas unitarias para payment-worker (Redis Streams, DLQ y MinIO S3)."""

from __future__ import annotations

import json
from typing import Any

from app import worker


class FakeS3Client:
    def __init__(self) -> None:
        self.objects: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        self.objects.append(kwargs)


class FakeRedisStream:
    def __init__(self) -> None:
        self.acked: list[tuple[str, str, str]] = []
        self.added: list[tuple[str, dict[str, Any]]] = []

    def xack(self, stream: str, group: str, msg_id: str) -> int:
        self.acked.append((stream, group, msg_id))
        return 1

    def xadd(self, stream: str, fields: dict[str, Any], **_: Any) -> str:
        self.added.append((stream, fields))
        return "1700000000001-0"


def test_evaluate_payment_rules(monkeypatch) -> None:
    assert worker.evaluate_payment({"total_amount": 0}) == ("REJECTED", "INVALID_AMOUNT")
    assert worker.evaluate_payment({"total_amount": 60000}) == ("REJECTED", "AMOUNT_LIMIT_EXCEEDED")

    monkeypatch.setattr(worker.random, "random", lambda: 0.5)
    assert worker.evaluate_payment({"total_amount": 250.0}) == ("APPROVED", None)

    monkeypatch.setattr(worker.random, "random", lambda: 0.01)
    assert worker.evaluate_payment({"total_amount": 250.0}) == ("REJECTED", "GATEWAY_DECLINED")


def test_upload_event_to_object_storage() -> None:
    fake_s3 = FakeS3Client()
    record = {"order_id": "abc-123", "status": "APPROVED", "total_amount": 120.5}

    key = worker.upload_event_to_object_storage(record, s3=fake_s3)
    assert key.startswith("raw/dt=")
    assert key.endswith(".json")
    assert len(fake_s3.objects) == 1
    body = json.loads(fake_s3.objects[0]["Body"].decode("utf-8"))
    assert body["order_id"] == "abc-123"


def test_handle_message_retries_and_routes_to_dlq(monkeypatch) -> None:
    fake_redis = FakeRedisStream()

    def failing_processor(_: dict[str, Any]) -> str:
        raise RuntimeError("DB timeout")

    monkeypatch.setattr(worker, "process_order_event", failing_processor)
    monkeypatch.setattr(worker, "MAX_RETRIES", 3)

    # Primer fallo (retries=0 -> reencola en stream principal con _retries=1)
    worker.handle_message(fake_redis, "1-0", {"order_id": "ord-1"})
    assert len(fake_redis.acked) == 1
    assert fake_redis.added[-1][0] == worker.STREAM_NAME
    assert fake_redis.added[-1][1]["_retries"] == "1"

    # Tercer fallo (retries=2 -> alcanza MAX_RETRIES=3 -> envía a DLQ)
    worker.handle_message(fake_redis, "2-0", {"order_id": "ord-1", "_retries": "2"})
    assert fake_redis.added[-1][0] == worker.DLQ_STREAM
    assert fake_redis.added[-1][1]["_original_message_id"] == "2-0"
