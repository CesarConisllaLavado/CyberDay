# Diseño e Implementación de una Arquitectura Cloud Resiliente, Escalable y Monitoreada para el Procesamiento de Pedidos y Transacciones de un Comercio Electrónico (CloudCommerce v2)

> **Nota sobre supuestos del entorno de ejecución:** Este documento y su prototipo reproducible están diseñados para ejecutarse localmente en **Windows 10/11 con PowerShell, Docker Desktop, Minikube (`--driver=docker --cni=calico`) y `kubectl`**, asignando mínimo **6 vCPU y 10 GiB RAM** al clúster. Todas las mediciones reales de latencia, throughput, recuperación y cotizaciones cloud vigentes aparecen marcadas con `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` para que el equipo registre evidencia propia sin inventar datos.

---

## Índice

1. [Resumen ejecutivo y ficha del proyecto](#1-resumen-ejecutivo-y-ficha-del-proyecto)
2. [Requisitos funcionales y no funcionales](#2-requisitos-funcionales-y-no-funcionales)
3. [Arquitectura propuesta](#3-arquitectura-propuesta)
4. [Diseño de infraestructura y redes (Módulo 1)](#4-diseño-de-infraestructura-y-redes-módulo-1)
5. [Diseño de aplicación y modelo de datos (Módulo 2)](#5-diseño-de-aplicación-y-modelo-de-datos-módulo-2)
6. [Implementación reproducible](#6-implementación-reproducible)
7. [Escalabilidad y resiliencia (Módulos 2 y 4)](#7-escalabilidad-y-resiliencia-módulos-2-y-4)
8. [Procesamiento distribuido con Apache Spark (Módulo 3)](#8-procesamiento-distribuido-con-apache-spark-módulo-3)
9. [Monitoreo y observabilidad (Módulo 4)](#9-monitoreo-y-observabilidad-módulo-4)
10. [Plan de pruebas y demostración](#10-plan-de-pruebas-y-demostración)
11. [Comparación económica: Data Center On-Premise vs Cloud (Módulo 5)](#11-comparación-económica-data-center-on-premise-vs-cloud-módulo-5)
12. [Seguridad y gestión de riesgos](#12-seguridad-y-gestión-de-riesgos)
13. [Cronograma y división del trabajo](#13-cronograma-y-división-del-trabajo)
14. [Guion de sustentación](#14-guion-de-sustentación)
15. [Conclusiones, limitaciones, trabajo futuro y referencias](#15-conclusiones-limitaciones-trabajo-futuro-y-referencias)
16. [Lista de verificación final](#16-lista-de-verificación-final)

---

## 1. Resumen ejecutivo y ficha del proyecto

### Ficha técnica

| Campo | Detalle |
|---|---|
| **Título** | Diseño e implementación de una arquitectura Cloud resiliente, escalable y monitoreada para el procesamiento de pedidos y transacciones de un comercio electrónico |
| **Nombre del prototipo** | **CloudCommerce v2** |
| **Problema** | Una tienda virtual sobre infraestructura tradicional sufre saturación, latencia elevada, errores de pago, puntos únicos de falla y ausencia de observabilidad durante picos de demanda como CyberDay. |
| **Objetivo general** | Diseñar, implementar y validar un prototipo de arquitectura cloud contenerizada y desacoplada capaz de distribuir carga, procesar transacciones en paralelo, analizar lotes distribuidos con Spark, monitorear el estado en tiempo real y recuperarse automáticamente ante fallas controladas. |
| **Objetivos específicos** | 1) Segmentar la red en zonas pública (DMZ) y privadas con políticas Zero-Trust.<br>2) Desplegar microservicios desacoplados en Kubernetes con réplicas, límites, HPA y PDB.<br>3) Ejecutar analítica distribuida sobre un clúster Apache Spark (Master + 2 Workers) leyendo desde Object Storage S3.<br>4) Instrumentar observabilidad por pod con Prometheus y Grafana y medir recuperación ante caos controlado.<br>5) Evaluar técnica y económicamente (CAPEX/OPEX) la solución frente a un Data Center físico on-premise. |
| **Alcance** | Flujo extremo a extremo de recepción de pedidos sintéticos, idempotencia, procesamiento asíncrono de pagos, persistencia relacional + Object Storage, análisis distribuido en Spark, monitoreo y prueba controlada de falla. |
| **Exclusiones** | No incluye storefront web completo, catálogo real, carrito, autenticación de usuarios finales ni integración con pasarelas bancarias reales. |
| **Alineación curricular** | Cubre los 5 módulos obligatorios: (1) Infraestructura y redes, (2) Contenedores y orquestación, (3) Procesamiento distribuido, (4) Resiliencia y monitoreo, (5) Data Center empresarial. |

---

## 2. Requisitos funcionales y no funcionales

### Requisitos funcionales (RF)

- **RF-01:** Recibir pedidos sintéticos vía HTTP `POST /api/v1/orders` a través de un API Gateway con validación estricta de contrato y respuesta asíncrona `202 Accepted`.
- **RF-02:** Garantizar **idempotencia** mediante `idempotency_key` para evitar cobros o pedidos duplicados ante reintentos de clientes.
- **RF-03:** Desacoplar el procesamiento de pagos mediante **Redis Streams** con Consumer Groups, confirmación explícita (`XACK`), recuperación de mensajes huérfanos (`XAUTOCLAIM`) y Dead Letter Queue (`orders:dlq`).
- **RF-04:** Persistir el estado transaccional en **PostgreSQL** (`PENDING`, `APPROVED`, `REJECTED`) y emitir eventos inmutables en **MinIO (S3)** para analítica.
- **RF-05:** Consultar el estado individual de pedidos (`GET /api/v1/orders/{id}`), listado (`GET /api/v1/orders`) y resumen agregado (`GET /api/v1/stats`).
- **RF-06:** Ejecutar un job distribuido en **Apache Spark (Master + 2 Workers)** que agregue transacciones por estado/método de pago, detecte picos por minuto y genere el top de productos en formatos Parquet y JSON.

### Requisitos no funcionales (RNF): Metas propuestas vs Resultados medidos

| ID | Categoría | Meta propuesta (prototipo) | Mecanismo de verificación | Resultado medido |
|---|---|---|---|---|
| **RNF-01** | Disponibilidad | 0% de pérdida de pedidos ante caída de 1 de 2 réplicas de `orders-api` o `payment-worker` | `chaos_recovery.ps1` durante carga sintética | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **RNF-02** | Rendimiento | Latencia p95 < 500 ms en `POST /api/v1/orders` bajo carga normal (100 req, conc. 10) | `load_test.py` + panel Grafana p95 | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **RNF-03** | Escalabilidad | Escalamiento horizontal de 2 a 6 réplicas en `orders-api` y `payment-worker` (HPA CPU 70% o escalado manual) | `kubectl get hpa -n cloudcommerce` | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **RNF-04** | Recuperación (RTO pod) | Reemplazo automático de pod caído en estado `Ready` en < 45 s | `chaos_recovery.ps1` | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **RNF-05** | Observabilidad | Recolección de métricas por pod cada 5 s y alertas automáticas | Prometheus Targets + Grafana Dashboard | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **RNF-06** | Seguridad básica | Contenedores microservicios non-root, políticas de red Zero-Trust y cero credenciales reales | `kubectl describe pod` + Calico NetworkPolicies | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |

---

## 3. Arquitectura propuesta

### Diagrama de arquitectura extremo a extremo

```mermaid
flowchart LR
    Client["Cliente / Load Tester<br/>(load_test.py)"] -->|HTTP :30080| GW["API Gateway Nginx<br/>Zona DMZ (2 réplicas)<br/>Rate Limit + X-Request-ID"]

    subgraph K8S["Kubernetes Namespace: cloudcommerce (Calico Zero-Trust)"]
        GW -->|ClusterIP :8000| API["orders-api (FastAPI)<br/>Zona App (2-6 réplicas HPA)<br/>ConnectionPool + Idempotencia"]
        API -->|SQL :5432| PG[("PostgreSQL 16<br/>StatefulSet + PVC RWO<br/>Almacenamiento de Bloques")]
        API -->|XADD :6379| REDIS[("Redis 7 Streams<br/>StatefulSet + AOF<br/>orders:stream / orders:dlq")]

        REDIS -->|XREADGROUP / XAUTOCLAIM| WORKER["payment-worker (Python)<br/>Zona App (2-6 réplicas HPA)<br/>XACK + Reintentos + DLQ"]
        WORKER -->|UPDATE :5432| PG
        WORKER -->|PutObject S3 :9000| MINIO[("MinIO Object Storage<br/>StatefulSet + PVC RWO<br/>s3a://cloudcommerce-lake")]

        subgraph SPARK["Zona Analytics — Apache Spark 3.5.3"]
            SM["Spark Master<br/>(:7077 / UI :30088)"]
            SW1["Spark Worker 1<br/>(1 core, 512Mi)"]
            SW2["Spark Worker 2<br/>(1 core, 512Mi)"]
            SM <--> SW1
            SM <--> SW2
        end

        MINIO <-->|S3A Read raw / Write Parquet+JSON| SPARK

        subgraph OBS["Zona Observability"]
            PROM["Prometheus<br/>K8s Pod Service Discovery<br/>(:30090)"]
            GRAF["Grafana<br/>Dashboards Provisionados<br/>(:30300)"]
            PROM --> GRAF
        end

        PROM -.->|Scrape /metrics por pod| API
        PROM -.->|Scrape /metrics por pod| WORKER
    end
```

### Flujo extremo a extremo de una transacción

1. El cliente envía `POST /api/v1/orders` al **API Gateway Nginx** (`zone: dmz`, puerto `30080`). Nginx aplica *rate limiting*, inyecta la cabecera de trazabilidad `X-Request-ID` y balancea la petición entre las réplicas activas de `orders-api`.
2. **`orders-api`** (`zone: app`) valida el payload con Pydantic, inserta el pedido en **PostgreSQL** con estado `PENDING` aplicando `ON CONFLICT (idempotency_key) DO NOTHING` (garantizando idempotencia atómica) y publica el evento en **Redis Streams** (`orders:stream`) retornando `202 Accepted`. Si Redis falla, ejecuta una compensación eliminando el registro `PENDING` para permitir un reintento limpio.
3. **`payment-worker`** (`zone: app`) consume mensajes en paralelo mediante el Consumer Group `payment-workers` (`XREADGROUP`). Evalúa las reglas de pago, actualiza PostgreSQL de manera idempotente (`WHERE status = 'PENDING'`), sube el evento inmutable en formato JSON particionado por fecha a **MinIO** (`raw/dt=YYYY-MM-DD/...`) y confirma con `XACK`. Si un worker cae antes del `XACK`, otro worker reclama el mensaje automáticamente mediante `XAUTOCLAIM`. Tras 3 fallos, el evento pasa a `orders:dlq`.
4. **Apache Spark** (`zone: analytics`) lee los objetos desde MinIO vía protocolo **S3A**, distribuye las etapas entre sus 2 Workers, calcula métricas agregadas y escribe resultados en **Parquet** y **JSON** de regreso en MinIO.
5. **Prometheus** descubre dinámicamente cada pod con la anotación `prometheus.io/scrape: "true"` y alimenta las alertas y el dashboard en **Grafana**.

---

## 4. Diseño de infraestructura y redes (Módulo 1)

### Segmentación lógica y mapeo Cloud vs Minikube

| Zona lógica | Etiqueta K8s | Componentes | Equivalente en Cloud público (ej. AWS / Azure / GCP) |
|---|---|---|---|
| **Zona Pública (DMZ)** | `zone: dmz` | `api-gateway` (Nginx, `NodePort 30080`) | Subred pública (`10.20.1.0/24`, `10.20.2.0/24`) con Application Load Balancer / API Gateway + WAF |
| **Zona Privada Aplicación** | `zone: app` | `orders-api`, `payment-worker` (`ClusterIP`) | Subred privada de cómputo (`10.20.10.0/24`, `10.20.11.0/24`) en EKS / AKS / GKE sin IP pública |
| **Zona Privada Datos** | `zone: data` | `postgres`, `redis`, `minio` (`StatefulSet`) | Subred privada de datos (`10.20.20.0/24`) + servicios administrados: RDS PostgreSQL, ElastiCache Redis y S3 |
| **Zona Privada Analítica** | `zone: analytics` | `spark-master`, `spark-worker` (2 réplicas) | Subred privada analítica (`10.20.30.0/24`) o EMR / Databricks / Dataproc |
| **Zona Observabilidad** | `zone: observability` | `prometheus`, `grafana` | VPC privada de monitoreo o Amazon Managed Prometheus + Managed Grafana |

### Políticas de tráfico (Zero-Trust)

Mediante **Calico CNI** y `k8s/01-network-policies.yaml` se aplica una política `default-deny-all` (Ingress + Egress) permitiendo únicamente DNS interno (puerto 53) y abriendo flujos explícitos:
- `api-gateway` -> `orders-api:8000`
- `orders-api` -> `postgres:5432`, `redis:6379`
- `payment-worker` -> `postgres:5432`, `redis:6379`, `minio:9000`
- `spark-master`/`spark-worker` <-> interno (`7077-7079, 8080-8081`) y -> `minio:9000`
- `prometheus` -> API Server K8s (`443/8443`) y pods con `monitoring: enabled` (`8000/8001`); `grafana` -> `prometheus:9090`.

### Justificación del almacenamiento

- **Almacenamiento de Bloques (`ReadWriteOnce` PVC en `StatefulSet`):** usado en PostgreSQL (datos ACID transaccionales), Redis (persistencia AOF para no perder el stream ante reinicios) y el backend de almacenamiento de MinIO. En cloud equivale a EBS gp3 / Azure Managed Disks.
- **Almacenamiento de Objetos S3-compatible (MinIO):** elegido para los eventos analíticos y salidas Parquet/JSON porque permite escritura concurrente sin bloqueos ni corrupción (objetos inmutables por evento) y lectura paralela nativa desde Spark Workers vía `s3a://`. En cloud equivale a Amazon S3 / Azure Blob Storage / GCS.

---

## 5. Diseño de aplicación y modelo de datos (Módulo 2)

### Contrato de API (`orders-api`)

- `POST /api/v1/orders` -> `202 Accepted`
  - Entrada: `idempotency_key`, `customer_id`, `product_sku`, `quantity` (1-100), `unit_price` (>0), `payment_method` (`CARD` | `YAPE_PLIN` | `TRANSFER`).
  - Salida: `id` (UUID), `total_amount`, `status` (`PENDING`), `request_id`, `duplicate` (`bool`).
- `GET /api/v1/orders/{order_id}` -> `200 OK` / `400` / `404`
- `GET /api/v1/orders?limit=20&status_filter=APPROVED` -> `200 OK`
- `GET /api/v1/stats` -> Resumen agregado por estado y facturación.
- `GET /healthz`, `GET /readyz`, `GET /metrics`.

### Modelo relacional (`orders` en PostgreSQL)

Tabla `orders` con clave primaria `id (UUID)`, restricción `UNIQUE (idempotency_key)`, restricciones `CHECK (quantity > 0)` y `CHECK (unit_price > 0)`, trazabilidad `request_id`, timestamps `created_at` / `updated_at` e índices sobre `created_at DESC` y `status`.

---

## 6. Implementación reproducible

### Estructura de carpetas (`CloudCommerce/`)

```text
CloudCommerce/
├── README.md
├── docs/
│   └── INFORME_PROYECTO_FINAL.md
├── gateway/
│   ├── Dockerfile
│   └── nginx.conf
├── services/
│   ├── orders-api/
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   ├── app/{__init__.py, config.py, db.py, main.py}
│   │   └── tests/test_orders_api.py
│   └── payment-worker/
│       ├── Dockerfile
│       ├── requirements.txt
│       ├── app/{__init__.py, worker.py}
│       └── tests/test_worker.py
├── spark/
│   ├── Dockerfile
│   └── analyze_orders.py
├── k8s/
│   ├── 00-namespace-config.yaml
│   ├── 01-network-policies.yaml
│   ├── 02-data-layer.yaml
│   ├── 03-microservices.yaml
│   ├── 04-spark-cluster.yaml
│   └── 05-monitoring.yaml
├── monitoring/
│   ├── prometheus/{prometheus.yml, alerts.yml}
│   └── grafana/
│       ├── provisioning/datasources/datasource.yml
│       ├── provisioning/dashboards/dashboard.yml
│       └── dashboards/cloudcommerce-dashboard.json
└── scripts/
    ├── deploy.ps1
    ├── load_test.py
    ├── run_spark_job.ps1
    ├── chaos_recovery.ps1
    └── cleanup.ps1
```

Los comandos completos de inicialización, despliegue, pruebas y limpieza están documentados en [README.md](../README.md).

---

## 7. Escalabilidad y resiliencia (Módulos 2 y 4)

- **Escalabilidad horizontal:** `orders-api` y `payment-worker` operan con **2 réplicas base** y `HorizontalPodAutoscaler` (`minReplicas: 2`, `maxReplicas: 6`, objetivo CPU 70%). Si el entorno local no alcanza suficiente saturación de CPU para disparar el HPA en tiempo de exposición, se puede demostrar el escalamiento manual en vivo mediante:
  ```powershell
  kubectl scale deployment/orders-api --replicas=4 -n cloudcommerce
  kubectl scale deployment/payment-worker --replicas=4 -n cloudcommerce
  ```
- **Probes y disponibilidad:** todos los servicios implementan `livenessProbe` (reinicio automático si el proceso se congela) y `readinessProbe` (exclusión del balanceo si faltan dependencias como PostgreSQL, Redis o MinIO).
- **PodDisruptionBudget (PDB):** `minAvailable: 1` en `api-gateway`, `orders-api` y `payment-worker`.
- **Tolerancia a fallo en mensajería:** Redis Streams mantiene los mensajes en la *Pending Entries List* (PEL) hasta recibir `XACK`. Si un `payment-worker` muere en medio de un pago, el worker sobreviviente ejecuta `XAUTOCLAIM` tras 30 s y procesa el pedido sin duplicarlo (gracias a `WHERE status = 'PENDING'` en PostgreSQL).
- **Límites de HA en el prototipo local:** Minikube corre en un solo nodo; además, PostgreSQL, Redis, MinIO, Spark Master, Prometheus y Grafana tienen `replicas: 1`. Por ello, **no constituye alta disponibilidad productiva**, sino un prototipo académico demostrable.

---

## 8. Procesamiento distribuido con Apache Spark (Módulo 3)

- **Topología:** 1 `spark-master` + 2 `spark-worker` (`1 core`, `512m` cada uno), construidos sobre `apache/spark:3.5.3-python3` con conectores `hadoop-aws-3.3.4` y `aws-java-sdk-bundle-1.12.262`.
- **Ejecución:** `./scripts/run_spark_job.ps1` invoca `spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/spark-jobs/analyze_orders.py`.
- **Etapas del DAG (Directed Acyclic Graph):**
  1. *Lectura S3A + Narrow Transformations:* lectura paralela de JSON desde `s3a://cloudcommerce-lake/raw/*/*.json`, filtrado de nulos, parseo de timestamps y truncado por minuto (`cache()`).
  2. *Wide Transformation (Shuffle 1):* `groupBy("status", "payment_method")` calculando volumen, ingresos, latencia media, percentil p95 y máxima.
  3. *Wide Transformation (Shuffle 2):* `groupBy("event_minute")` para detección de picos por minuto y tasa porcentual de rechazo.
  4. *Wide Transformation (Shuffle 3):* `groupBy("product_sku")` sobre pedidos aprobados para obtener el ranking de ingresos.
  5. *Escritura distribuida:* exportación en formato columnar **Parquet** y **JSON** hacia `s3a://cloudcommerce-lake/analytics/`.

---

## 9. Monitoreo y observabilidad (Módulo 4)

Prometheus utiliza **Kubernetes Pod Service Discovery** (`role: pod`) con un `ServiceAccount` y `Role` de solo lectura en `cloudcommerce`, descubriendo cada réplica por separado (`app`, `pod`, `zone`).

### Consultas PromQL clave

| Indicador | Consulta PromQL | Umbral de alerta |
|---|---|---|
| Pods activos por servicio | `sum by (app) (up{app=~"orders-api\|payment-worker"})` | `< 2` (15s warning) / `== 0` (10s critical) |
| Latencia HTTP p95 | `histogram_quantile(0.95, sum(rate(orders_api_http_request_duration_seconds_bucket[1m])) by (le))` | `> 0.5 s` durante 30s |
| Tasa de errores 5xx | `sum(rate(orders_api_http_requests_total{status_code=~"5.."}[1m]))` | `> 0.1 req/s` durante 20s |
| Backlog pendiente de ACK | `max(payment_worker_stream_pending)` | `> 50` mensajes durante 30s |
| Mensajes en DLQ | `max(payment_worker_dlq_length)` | `> 0` mensajes durante 15s |
| CPU por pod (cores/s) | `rate(process_cpu_seconds_total{app=~"orders-api\|payment-worker"}[1m])` | Tendencia / correlación con HPA |
| Memoria residente por pod | `process_resident_memory_bytes{app=~"orders-api\|payment-worker"} / 1024 / 1024` | Cercanía a límite `512 MiB` |

---

## 10. Plan de pruebas y demostración

| Caso | Descripción | Comando principal | Evidencia a capturar | Resultado real |
|---|---|---|---|---|
| **TC-01** | Despliegue y salud inicial | `./scripts/deploy.ps1` | Todos los pods `Ready` y PVCs `Bound` | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TC-02** | Idempotencia y carga normal | `python ./scripts/load_test.py --url $gw --requests 100 --concurrency 10 --test-idempotency` | `duplicate=True` en intento 2; 100% HTTP 202; p95 < 500 ms | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TC-03** | Pico CyberDay y escalamiento | `python ./scripts/load_test.py --url $gw --requests 500 --concurrency 40` | Gráfica de throughput, latencia y CPU/HPA en Grafana | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TC-04** | Procesamiento distribuido Spark | `./scripts/run_spark_job.ps1` | Tablas en consola + captura DAG en Spark UI (`:30088`) + Parquet en MinIO (`:30901`) | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TC-05** | Caída controlada y recuperación | `./scripts/chaos_recovery.ps1 -TargetApp payment-worker` | Captura antes/durante/después en `kubectl` y Grafana + RTO en segundos | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TC-06** | Pruebas unitarias automatizadas | `pytest` en `orders-api` y `payment-worker` | 100% de tests en verde | `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |

---

## 11. Comparación económica: Data Center On-Premise vs Cloud (Módulo 5)

> **Transparencia metodológica:** El prototipo académico local en Minikube tiene costo monetario directo de **USD 0** (usa hardware existente del equipo). Para el escenario empresarial (tienda e-commerce con tráfico base moderado y picos 5x en campañas CyberDay), se presenta el modelo de cálculo CAPEX/OPEX a un horizonte de **36 meses (3 años)**. Los valores monetarios deben completarse con cotizaciones oficiales vigentes de un proveedor elegido (AWS Pricing Calculator, Azure Pricing Calculator o GCP Pricing Calculator) y un proveedor local de servidores.

### Supuestos del escenario empresarial (horizonte: 36 meses)

- **Carga base:** 2 servidores de aplicación, 1 servidor de base de datos + réplica, almacenamiento 2 TB SSD + 5 TB analítico, tráfico promedio 50 req/s.
- **Carga pico (CyberDay, 15 días/año):** 5x demanda en capa de aplicación y procesamiento batch Spark.
- **Fórmula de Costo Total de Propiedad (TCO a 36 meses):**
  $$\text{TCO}_{36\text{m}} = \text{CAPEX}_{\text{inicial}} + \sum_{m=1}^{36} \text{OPEX}_{m}$$

### Matriz comparativa CAPEX / OPEX (On-Premise vs Cloud)

| Rubro | Data Center On-Premise (físico) | Arquitectura Cloud (Managed K8s + RDS + S3 + EMR) | Factores a cotizar |
|---|---|---|---|
| **Cómputo (CAPEX)** | Compra de servidores sobredimensionados para soportar el pico 5x (subutilizados 95% del año) | USD 0 (modelo pago por uso) | Cotización servidores rack + garantías `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **Red y seguridad** | Switches redundantes, firewall físico, doble enlace ISP dedicado | VPC, ALB, NAT Gateway, transferencia de salida (egress) | Tarifa mensual ISP + GB egress/mes `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **Energía y UPS** | Consumo eléctrico 24/7 + UPS + grupo electrógeno (PUE estimado 1.6–2.0) | Incluido en tarifa cloud | kWh local × consumo rack × PUE `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **Climatización** | Aire acondicionado de precisión y mantenimiento preventivo | Incluido en tarifa cloud | Costo equipo HVAC + mantenimiento `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **Almacenamiento** | SAN/NAS redundante + discos de respaldo | EBS (bloques) + S3 (objetos) con políticas de ciclo de vida | USD/GB-mes según región `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **Operación (OPEX)** | Administración física, reemplazo de hardware, soporte 24/7 | DevOps/SRE enfocado en arquitectura, autoscaling y FinOps | Horas hombre/mes `[COMPLETAR TRAS LA IMPLEMENTACIÓN]` |
| **TCO Total (36 meses)** | `[COMPLETAR CON COTIZACIÓN LOCAL]` | `[COMPLETAR CON CALCULADORA CLOUD]` | Comparar punto de equilibrio y elasticidad |

### Ventajas y desventajas resumidas

- **Cloud:** elimina CAPEX inicial, permite elasticidad real en CyberDay (pagar por el pico solo cuando ocurre), delega energía/climatización y ofrece alta disponibilidad multi-AZ nativa. *Desventajas:* riesgo de sobrecostos si no hay gobernanza FinOps, dependencia de proveedor (*vendor lock-in*) y costos de transferencia de datos (*egress*).
- **On-Premise:** control físico total, latencia predecible en red local y costo marginal menor solo cuando la carga es 100% constante y predecible. *Desventajas:* alto CAPEX, aprovisionamiento lento (semanas) y sobrecosto energético/climatización.

---

## 12. Seguridad y gestión de riesgos

| Control implementado en el prototipo | Riesgo mitigado | Evolución requerida para producción |
|---|---|---|
| Contenedores `non-root` (`runAsNonRoot: true`, `drop: ["ALL"]`) | Escalada de privilegios en contenedor | Firmado de imágenes (Cosign) + escaneo CVE en CI/CD |
| `NetworkPolicy` Zero-Trust con Calico | Movimiento lateral hacia PostgreSQL/Redis/MinIO | Service Mesh (Istio/Linkerd) con mTLS automático |
| `Secret` de Kubernetes separado de código y `ConfigMap` | Exposición accidental de contraseñas en código | External Secrets Operator + AWS Secrets Manager / Vault |
| Rate limiting en Nginx (`150r/s`, `burst=300`) | Saturación por picos abusivos o DoS básico | WAF administrado + TLS 1.3 en borde |
| RBAC mínimo (`Role` solo en namespace `cloudcommerce` para Prometheus) | Compromiso de credenciales del clúster completo | Auditoría de API Server y rotación automática de tokens |

---

## 13. Cronograma y división del trabajo (Equipo de 4 integrantes)

| Integrante / Rol | Módulos asignados | Entregables y evidencias | Semanas |
|---|---|---|---|
| **Integrante 1 — Red e Infraestructura** | Módulo 1 (Redes y Almacenamiento) | Topología, API Gateway Nginx, Calico `NetworkPolicy`, StatefulSets/MinIO y capturas de aislamiento | Sem. 15–16 |
| **Integrante 2 — Microservicios y K8s** | Módulo 2 (Contenedores y Orquestación) | `orders-api`, `payment-worker`, Redis Streams/DLQ, HPA, PDB, pruebas unitarias y `load_test.py` | Sem. 15–17 |
| **Integrante 3 — Big Data y Observabilidad** | Módulos 3 y 4 (Spark + Prometheus/Grafana) | Clúster Spark Master+2 Workers, `analyze_orders.py` (DAG), Prometheus K8s SD, Grafana y `chaos_recovery.ps1` | Sem. 16–17 |
| **Integrante 4 — FinOps, Seguridad e Informe** | Módulo 5 (Data Center) + Integración | Análisis CAPEX/OPEX con cotizaciones reales, matriz de riesgos, consolidación del informe y presentación | Sem. 16–18 |

---

## 14. Guion de sustentación (15 minutos sugeridos)

1. **Introducción y problema (2 min):** contexto de caída en CyberDay, objetivos y alcance mínimo demostrable.
2. **Arquitectura y redes — Módulo 1 (2.5 min):** explicar zonas DMZ/App/Data/Analytics/Observability, Zero-Trust con Calico y por qué MinIO (objetos) + PVCs (bloques).
3. **Microservicios, desacoplamiento y demo de carga — Módulo 2 (3 min):** ejecutar `load_test.py --test-idempotency`, mostrar `X-Request-ID`, idempotencia y Redis Streams.
4. **Analítica distribuida — Módulo 3 (2.5 min):** ejecutar `run_spark_job.ps1`, mostrar salidas y DAG en Spark Master UI (`:30088`).
5. **Monitoreo y caos controlado — Módulo 4 (3 min):** mostrar dashboard en Grafana, ejecutar `chaos_recovery.ps1 -TargetApp payment-worker`, evidenciar caída y recuperación automática sin pérdida de pedidos.
6. **Data Center On-Premise vs Cloud y cierre — Módulo 5 (2 min):** mostrar tabla CAPEX/OPEX, limitaciones honestas del prototipo y conclusiones.

### Posibles preguntas del docente y respuestas clave

- **¿Por qué cambiaron de listas Redis (`BLPOP`) a Redis Streams?** Porque `BLPOP` elimina el mensaje al leerlo; si el worker muere a mitad del pago, el pedido se pierde. Con Redis Streams (`XREADGROUP` + `XACK` + `XAUTOCLAIM`), otro worker recupera mensajes pendientes automáticamente y los fallos persistentes pasan a la DLQ.
- **¿Por qué usar MinIO en lugar de un volumen compartido hostpath?** Porque escribir concurrentemente en un mismo archivo desde múltiples pods corrompe líneas y no escala en cloud. MinIO replica el patrón S3 real mediante objetos inmutables particionados que Spark lee en paralelo vía S3A.
- **¿Este prototipo tiene alta disponibilidad real de producción?** No; al correr en un solo nodo Minikube y tener una réplica de PostgreSQL, Redis y Spark Master, demuestra los mecanismos de resiliencia en la capa stateless y mensajería, pero producción requiere múltiples zonas de disponibilidad y bases de datos administradas Multi-AZ.

---

## 15. Conclusiones, limitaciones, trabajo futuro y referencias

### Conclusiones

- El rediseño en **CloudCommerce v2** resuelve las vulnerabilidades estructurales de una arquitectura monolítica o acoplada, demostrando aislamiento de red, procesamiento asíncrono confiable, observabilidad granular por pod y analítica distribuida en un entorno 100% reproducible.

### Limitaciones y trabajo futuro

- Migrar el despliegue de Minikube a un clúster cloud gestionado (EKS/AKS/GKE) mediante **Terraform** y **Helm**.
- Sustituir PostgreSQL/Redis/MinIO locales por servicios gestionados Multi-AZ y agregar **OpenTelemetry** para trazabilidad distribuida completa.
- Incorporar métricas de cola en KEDA para autoscaling basado en profundidad de Redis Streams (no solo CPU).

### Referencias

- Kubernetes Documentation — *Workloads, Network Policies, Horizontal Pod Autoscaling y Pod Disruption Budgets*: https://kubernetes.io/docs/
- Apache Spark Documentation — *Spark Standalone Mode & Cloud Integration (S3A)*: https://spark.apache.org/docs/latest/
- Prometheus Documentation — *Kubernetes Service Discovery (`kubernetes_sd_configs`)*: https://prometheus.io/docs/prometheus/latest/configuration/configuration/
- Redis Documentation — *Redis Streams & Consumer Groups*: https://redis.io/docs/latest/develop/data-types/streams/
- MinIO Documentation — *Object Storage for Kubernetes*: https://min.io/docs/
- Project Calico Documentation — *Kubernetes Network Policy*: https://docs.tigera.io/calico/latest/about/

---

## 16. Lista de verificación final

- [ ] Minikube iniciado con `--cni=calico` y addons `storage-provisioner` y `metrics-server` habilitados.
- [ ] `./scripts/deploy.ps1` ejecutado sin errores y todos los pods en estado `Running`/`Ready`.
- [ ] Prueba de idempotencia y carga (`load_test.py`) ejecutada y métricas anotadas en la Sección 2 y Sección 10.
- [ ] Job PySpark (`run_spark_job.ps1`) ejecutado con capturas de Spark UI y archivos Parquet en MinIO.
- [ ] Prueba controlada de falla (`chaos_recovery.ps1`) ejecutada con evidencias antes/durante/después en Grafana.
- [ ] Tabla CAPEX/OPEX (Sección 11) completada con cotizaciones reales de calculadora cloud y proveedor local.
- [ ] Pruebas unitarias (`pytest`) ejecutadas y aprobadas.
