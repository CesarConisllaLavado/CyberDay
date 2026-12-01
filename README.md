# CloudCommerce v2 — Arquitectura Cloud Resiliente, Escalable y Monitoreada

Prototipo académico rediseñado desde cero para el procesamiento de pedidos y transacciones en campañas de alta demanda (CyberDay). Mejora sustancialmente la arquitectura inicial incorporando **API Gateway Nginx en zona DMZ**, **Redis Streams con Consumer Groups + DLQ + XAUTOCLAIM**, **Object Storage S3-compatible (MinIO)**, **StatefulSets con persistencia de bloques**, **Prometheus con Kubernetes Pod Service Discovery** y **endurecimiento de seguridad (non-root, PDB, Zero-Trust NetworkPolicies)**.

> **Documentación académica completa (15 secciones):** consulta [docs/INFORME_PROYECTO_FINAL.md](docs/INFORME_PROYECTO_FINAL.md).

---

## Mejoras clave respecto a la versión anterior (`CyberDay`)

| Área | Versión anterior (`CyberDay`) | Nueva arquitectura (`CloudCommerce v2`) |
|---|---|---|
| **Exposición / Red** | `orders-api` expuesto directo por `NodePort` | **API Gateway Nginx** en zona `dmz` (`NodePort 30080`), rate limiting, `X-Request-ID`, `orders-api` en zona privada `app` |
| **Mensajería** | Redis `RPUSH`/`BLPOP` (riesgo de pérdida si cae un worker) | **Redis Streams (`XREADGROUP`/`XACK`)**, recuperación de huérfanos (`XAUTOCLAIM`) y **Dead Letter Queue (`orders:dlq`)** |
| **Almacenamiento analítico** | Archivo compartido `orders.jsonl` sobre PVC `ReadWriteMany` hostpath | **MinIO (S3 Object Storage)** con objetos JSON inmutables particionados por fecha (`raw/dt=YYYY-MM-DD/...`) y salida **Parquet/JSON** |
| **Persistencia de datos** | `Deployment` para PostgreSQL y Redis sin persistencia | **`StatefulSet`** con `volumeClaimTemplates` (RWO) para PostgreSQL, Redis (con AOF) y MinIO |
| **Observabilidad** | Scrape estático al `Service` (oculta pods individuales) | **Kubernetes Pod Service Discovery** con RBAC mínimo: métricas y CPU/RAM **por pod**, backlog de stream y DLQ |
| **Resiliencia y seguridad** | Contenedores como `root`, HPA solo en API, sin PDB | Contenedores **non-root**, `PodDisruptionBudget`, HPA en API **y** Worker, `ConnectionPool` en PostgreSQL y `LimitRange` |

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

## 2. Desplegar toda la plataforma

Desde la carpeta `CloudCommerce`:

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

- **Grafana:** usuario `admin`, contraseña `cloudcommerce_grafana_demo` (carpeta **CloudCommerce** -> dashboard **CloudCommerce v2 — Observabilidad CyberDay**).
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
