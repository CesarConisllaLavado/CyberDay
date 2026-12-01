"""Pruebas unitarias para orders-api (CloudCommerce v2)."""

from __future__ import annotations

import os
from contextlib import contextmanager
from decimal import Decimal
from typing import Any

os.environ["APP_ENV"] = "test"

from fastapi.testclient import TestClient

from app import main as api_main


class FakeCursor:
    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self.store = store
        self._result: Any = None

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        normalized = " ".join(sql.split()).upper()
        if normalized.startswith("INSERT INTO ORDERS"):
            (
                order_id,
                idem_key,
                customer_id,
                product_sku,
                quantity,
                unit_price,
                total_amount,
                payment_method,
                request_id,
            ) = params
            if idem_key in self.store:
                self._result = None
            else:
                row = {
                    "id": order_id,
                    "idempotency_key": idem_key,
                    "customer_id": customer_id,
                    "product_sku": product_sku,
                    "quantity": quantity,
                    "unit_price": Decimal(unit_price),
                    "total_amount": Decimal(total_amount),
                    "payment_method": payment_method,
                    "status": "PENDING",
                    "error_reason": None,
                    "request_id": request_id,
                }
                self.store[idem_key] = row
                self._result = row
        elif "WHERE IDEMPOTENCY_KEY = %S" in normalized:
            self._result = self.store.get(params[0])
        elif normalized.startswith("DELETE FROM ORDERS"):
            target_id = params[0]
            for k, v in list(self.store.items()):
                if v["id"] == target_id and v["status"] == "PENDING":
                    del self.store[k]
        elif normalized.startswith("SELECT 1"):
            self._result = {"?column?": 1}

    def fetchone(self) -> Any:
        return self._result


class FakeConn:
    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self.store = store

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.store)

    def commit(self) -> None:
        return None


class FakeRedis:
    def __init__(self, fail_xadd: bool = False) -> None:
        self.fail_xadd = fail_xadd
        self.events: list[tuple[str, dict[str, Any]]] = []

    def ping(self) -> bool:
        return True

    def xadd(self, stream: str, fields: dict[str, Any], **_: Any) -> str:
        if self.fail_xadd:
            raise RuntimeError("Redis stream unavailable")
        self.events.append((stream, fields))
        return "1700000000000-0"


def _patch_dependencies(monkeypatch, store: dict[str, dict[str, Any]], fake_redis: FakeRedis) -> None:
    @contextmanager
    def fake_get_connection():
        yield FakeConn(store)

    monkeypatch.setattr(api_main, "get_connection", fake_get_connection)
    monkeypatch.setattr(api_main, "get_redis_client", lambda: fake_redis)


def test_healthz_and_metrics() -> None:
    client = TestClient(api_main.app)
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    assert "orders_api_http_requests_total" in metrics_resp.text


def test_create_order_and_idempotency(monkeypatch) -> None:
    store: dict[str, dict[str, Any]] = {}
    fake_redis = FakeRedis()
    _patch_dependencies(monkeypatch, store, fake_redis)

    client = TestClient(api_main.app)
    payload = {
        "idempotency_key": "idem-order-0001",
        "customer_id": "cust-101",
        "product_sku": "LAPTOP-PRO-15",
        "quantity": 2,
        "unit_price": 500.50,
        "payment_method": "CARD",
    }

    r1 = client.post("/api/v1/orders", json=payload, headers={"X-Request-ID": "req-123"})
    assert r1.status_code == 202
    data1 = r1.json()
    assert data1["duplicate"] is False
    assert data1["total_amount"] == 1001.0
    assert data1["request_id"] == "req-123"
    assert len(fake_redis.events) == 1

    # Reintento con la misma idempotency_key: no debe duplicar ni publicar otro evento
    r2 = client.post("/api/v1/orders", json=payload)
    assert r2.status_code == 202
    data2 = r2.json()
    assert data2["duplicate"] is True
    assert data2["id"] == data1["id"]
    assert len(fake_redis.events) == 1


def test_create_order_rolls_back_when_redis_fails(monkeypatch) -> None:
    store: dict[str, dict[str, Any]] = {}
    fake_redis = FakeRedis(fail_xadd=True)
    _patch_dependencies(monkeypatch, store, fake_redis)

    client = TestClient(api_main.app)
    payload = {
        "idempotency_key": "idem-order-fail",
        "customer_id": "cust-202",
        "product_sku": "PHONE-X12",
        "quantity": 1,
        "unit_price": 899.00,
        "payment_method": "YAPE_PLIN",
    }

    resp = client.post("/api/v1/orders", json=payload)
    assert resp.status_code == 503
    assert "idem-order-fail" not in store


def test_invalid_uuid_returns_400() -> None:
    client = TestClient(api_main.app)
    resp = client.get("/api/v1/orders/not-a-valid-uuid")
    assert resp.status_code == 400
