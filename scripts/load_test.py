"""Generador de carga sintética (normal, pico CyberDay e idempotencia) para CloudCommerce."""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import json
import random
import statistics
import time
import urllib.error
import urllib.request
import uuid

SKUS = ["LAPTOP-PRO-15", "PHONE-X12", "HEADSET-BT", "MONITOR-4K", "SSD-2TB", "TABLET-AIR"]
METHODS = ["CARD", "YAPE_PLIN", "TRANSFER"]


def send_order(
    base_url: str,
    idempotency_key: str | None = None,
    timeout: float = 5.0,
) -> tuple[bool, int, float, dict | None]:
    payload = {
        "idempotency_key": idempotency_key or f"cyberday-{uuid.uuid4()}",
        "customer_id": f"cust-{random.randint(1000, 9999)}",
        "product_sku": random.choice(SKUS),
        "quantity": random.randint(1, 3),
        "unit_price": round(random.uniform(49.9, 1499.9), 2),
        "payment_method": random.choice(METHODS),
    }
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/api/v1/orders",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            elapsed_ms = (time.perf_counter() - start) * 1000
            body = json.loads(resp.read().decode("utf-8"))
            return 200 <= resp.status < 300, resp.status, elapsed_ms, body
    except urllib.error.HTTPError as err:
        elapsed_ms = (time.perf_counter() - start) * 1000
        return False, err.code, elapsed_ms, None
    except Exception:
        elapsed_ms = (time.perf_counter() - start) * 1000
        return False, 0, elapsed_ms, None


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, int(pct * len(sorted_values)) - 1))
    return sorted_values[idx]


def run_idempotency_check(base_url: str) -> None:
    key = f"idem-check-{uuid.uuid4()}"
    ok1, code1, _, body1 = send_order(base_url, idempotency_key=key)
    ok2, code2, _, body2 = send_order(base_url, idempotency_key=key)
    print("\n=== VERIFICACION DE IDEMPOTENCIA ===")
    print(f"Intento 1 -> HTTP {code1} | order_id={body1['id'] if body1 else None} | duplicate={body1['duplicate'] if body1 else None}")
    print(f"Intento 2 -> HTTP {code2} | order_id={body2['id'] if body2 else None} | duplicate={body2['duplicate'] if body2 else None}")
    if not (ok1 and ok2 and body1 and body2 and body1["id"] == body2["id"] and body2["duplicate"] is True):
        raise SystemExit("ERROR: Falló la verificación de idempotencia.")
    print("Resultado: OK (sin pedidos duplicados).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Prueba de carga para CloudCommerce API Gateway")
    parser.add_argument("--url", default="http://127.0.0.1:30080", help="URL base del API Gateway")
    parser.add_argument("--requests", type=int, default=100, help="Número total de pedidos")
    parser.add_argument("--concurrency", type=int, default=10, help="Hilos concurrentes")
    parser.add_argument("--test-idempotency", action="store_true", help="Ejecuta prueba previa de idempotencia")
    args = parser.parse_args()

    if args.test_idempotency:
        run_idempotency_check(args.url)

    print(f"\nEnviando {args.requests} pedidos a {args.url} (concurrencia={args.concurrency})...")
    start_all = time.perf_counter()
    latencies: list[float] = []
    status_counts: collections.Counter[int] = collections.Counter()
    ok_count = 0
    err_count = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(send_order, args.url) for _ in range(args.requests)]
        for fut in concurrent.futures.as_completed(futures):
            ok, code, elapsed_ms, _ = fut.result()
            latencies.append(elapsed_ms)
            status_counts[code] += 1
            if ok:
                ok_count += 1
            else:
                err_count += 1

    total_time = time.perf_counter() - start_all
    latencies.sort()

    print("\n=== RESULTADO DE PRUEBA DE CARGA ===")
    print(f"Total enviados : {args.requests}")
    print(f"Exitosos (2xx) : {ok_count}")
    print(f"Fallidos       : {err_count}")
    print(f"Códigos HTTP   : {dict(status_counts)}")
    print(f"Tiempo total   : {total_time:.2f} s")
    print(f"Throughput     : {args.requests / total_time:.2f} req/s")
    if latencies:
        print(f"Latencia media : {statistics.mean(latencies):.2f} ms")
        print(f"Latencia p50   : {percentile(latencies, 0.50):.2f} ms")
        print(f"Latencia p95   : {percentile(latencies, 0.95):.2f} ms")
        print(f"Latencia p99   : {percentile(latencies, 0.99):.2f} ms")
        print(f"Latencia max   : {max(latencies):.2f} ms")

    if err_count:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
