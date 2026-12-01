# CloudCommerce — Arquitectura Cloud Resiliente, Escalable y Monitoreada

Prototipo académico de arquitectura cloud para el procesamiento de pedidos y transacciones en campañas de alta demanda (CyberDay). Implementa **API Gateway Nginx en zona DMZ**, **microservicios FastAPI y Worker asíncrono**, **Redis Streams con Consumer Groups, `XAUTOCLAIM` y Dead Letter Queue**, **PostgreSQL**, **Object Storage S3-compatible (MinIO)**, **Apache Spark (Master + 2 Workers)** y observabilidad por pod con **Prometheus y Grafana**.

> **Documentación académica completa:** consulta [docs/INFORME_PROYECTO_FINAL.md](docs/INFORME_PROYECTO_FINAL.md).

---

## Componentes principales

| Capa | Tecnología | Rol en la arquitectura |
|---|---|---|
| **Zona DMZ (Entrada)** | Nginx (`api-gateway`) | Único punto de entrada (`NodePort 30080`), balanceo L7, *rate limiting* y trazabilidad `X-Request-ID`. |
| **Zona App (Microservicios)** | FastAPI (`orders-api`) + Python (`payment-worker`) | Validación, idempotencia atómica, *connection pooling*, procesamiento asíncrono con reintentos y DLQ. |
| **Zona Data (Persistencia y Mensajería)** | PostgreSQL 16 + Redis 7 Streams + MinIO S3 | `StatefulSet` con volúmenes persistentes RWO; almacenamiento relacional ACID, streams con ACK y objetos JSON/Parquet. |
| **Zona Analytics (Big Data)** | Apache Spark 3.5.3 (Master + 2 Workers) | Procesamiento distribuido vía `spark-submit` leyendo y escribiendo en MinIO mediante protocolo S3A. |
| **Zona Observability** | Prometheus (K8s Pod SD) + Grafana | Descubrimiento dinámico de réplicas, métricas de negocio/recursos por pod y alertas automáticas. |
| **Seguridad y Resiliencia** | Calico Zero-Trust, HPA, PDB, Non-Root | Políticas `default-deny-all`, autoscaling en API y Worker, `PodDisruptionBudget` y contenedores sin privilegios. |

---

## Requisitos previos (Windows / PowerShell)

- Docker Desktop en ejecución (con al menos **6 vCPU y 10 GiB RAM** asignados).
- Minikube, `kubectl` y Python 3.12+ disponibles en `PATH`.

---

## 1. Iniciar Minikube con Calico y Metrics Server

```powershell
minikube start -p minikube --driver=docker --container-runtime=containerd --cni=calico --cpus=6 --memory=10240
kubectl config use-context minikube
minikube addons enable storage-provisioner -p minikube
minikube addons enable metrics-server -p minikube
```

Verifica que Calico y el nodo estén listos:

```powershell
kubectl get nodes
kubectl get pods -n kube-system | Select-String calico
```

---

## 2. Desplegar la plataforma

Desde la raíz del proyecto:

```powershell
./scripts/deploy.ps1
```

El script construye las 4 imágenes locales (`api-gateway`, `orders-api`, `payment-worker`, `spark` con conectores S3A), las carga en Minikube y aplica todos los manifiestos en orden.

---

## 3. Ejecutar pruebas de carga e idempotencia

Obtén la URL del API Gateway (zona DMZ):

```powershell
$gw = minikube -p minikube service api-gateway -n cloudcommerce --url
$gw
```

Prueba carga normal + verificación de idempotencia:

```powershell
python ./scripts/load_test.py --url $gw --requests 100 --concurrency 10 --test-idempotency
```

Prueba pico CyberDay:

```powershell
python ./scripts/load_test.py --url $gw --requests 500 --concurrency 40
```

Consulta el resumen en vivo desde PostgreSQL:

```powershell
Invoke-RestMethod -Method Get -Uri "$gw/api/v1/stats"
```

---

## 4. Ejecutar análisis distribuido en Apache Spark (Master + 2 Workers)

Una vez procesados los pedidos y almacenados en MinIO (`s3a://cloudcommerce-lake/raw/`):

```powershell
./scripts/run_spark_job.ps1
```

Puedes abrir la Web UI de Spark para ver el DAG y las etapas ejecutadas en los 2 Workers:

```powershell
minikube -p minikube service spark-master -n cloudcommerce --url
```

Y explorar los archivos Parquet/JSON generados en la consola de MinIO (`cloudcommerce` / `cloudcommerce_minio_demo`):

```powershell
minikube -p minikube service minio-console -n cloudcommerce --url
```

---

## 5. Monitoreo en Prometheus y Grafana

```powershell
minikube -p minikube service grafana -n cloudcommerce --url
minikube -p minikube service prometheus -n cloudcommerce --url
```

- **Grafana:** usuario `admin`, contraseña `cloudcommerce_grafana_demo` (carpeta **CloudCommerce** -> dashboard **CloudCommerce — Observabilidad CyberDay**).
- **Prometheus:** verifica en `Status -> Targets` que cada pod de `orders-api` y `payment-worker` aparece descubierto individualmente.

---

## 6. Prueba controlada de caída y recuperación

```powershell
./scripts/chaos_recovery.ps1 -TargetApp payment-worker
```

También puedes probar `-TargetApp orders-api`, `api-gateway` o `spark-worker`. Observa en Grafana cómo el contador de pods baja de `2` a `1` y vuelve a `2` automáticamente sin perder pedidos gracias a Redis Streams (`XAUTOCLAIM`).

---

## 7. Pruebas unitarias locales

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r services/orders-api/requirements.txt
python -m pip install -r services/payment-worker/requirements.txt
$env:PYTHONPATH = "services/orders-api"
python -m pytest services/orders-api/tests -q
$env:PYTHONPATH = "services/payment-worker"
python -m pytest services/payment-worker/tests -q
```

---

## 8. Limpieza del entorno

```powershell
./scripts/cleanup.ps1
minikube stop -p minikube
```
