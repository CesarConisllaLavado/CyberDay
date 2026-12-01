param(
    [string]$Namespace = "cloudcommerce",
    [string]$MinikubeProfile = "minikube"
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot

$context = kubectl config current-context
if ($context -notmatch "minikube") {
    throw "Contexto actual '$context' no corresponde a Minikube. Ejecuta: kubectl config use-context $MinikubeProfile"
}

$nodes = kubectl get nodes --no-headers 2>$null
if (-not $nodes) {
    throw "No hay nodos Kubernetes listos. Inicia Minikube primero."
}

Write-Host "1. Construyendo imagenes Docker (gateway, orders-api, payment-worker, spark)..." -ForegroundColor Cyan
docker build -t cloudcommerce/api-gateway:2.0.0 "$RootDir\gateway"
if ($LASTEXITCODE -ne 0) { throw "Falló build de api-gateway." }

docker build -t cloudcommerce/orders-api:2.0.0 "$RootDir\services\orders-api"
if ($LASTEXITCODE -ne 0) { throw "Falló build de orders-api." }

docker build -t cloudcommerce/payment-worker:2.0.0 "$RootDir\services\payment-worker"
if ($LASTEXITCODE -ne 0) { throw "Falló build de payment-worker." }

docker build -t cloudcommerce/spark:2.0.0 "$RootDir\spark"
if ($LASTEXITCODE -ne 0) { throw "Falló build de spark." }

Write-Host "2. Cargando imagenes en Minikube ($MinikubeProfile)..." -ForegroundColor Cyan
foreach ($img in @(
    "cloudcommerce/api-gateway:2.0.0",
    "cloudcommerce/orders-api:2.0.0",
    "cloudcommerce/payment-worker:2.0.0",
    "cloudcommerce/spark:2.0.0"
)) {
    minikube -p $MinikubeProfile image load $img
    if ($LASTEXITCODE -ne 0) { throw "Falló la carga de $img en Minikube." }
}

Write-Host "3. Aplicando namespace, configuracion y NetworkPolicies Zero-Trust..." -ForegroundColor Cyan
kubectl apply -f "$RootDir\k8s\00-namespace-config.yaml"
kubectl apply -f "$RootDir\k8s\01-network-policies.yaml"

Write-Host "4. Creando ConfigMaps desde archivos fuente (Spark, Prometheus, Grafana)..." -ForegroundColor Cyan
kubectl create configmap spark-jobs-config `
    --from-file=analyze_orders.py="$RootDir\spark\analyze_orders.py" `
    -n $Namespace --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap prometheus-config `
    --from-file=prometheus.yml="$RootDir\monitoring\prometheus\prometheus.yml" `
    --from-file=alerts.yml="$RootDir\monitoring\prometheus\alerts.yml" `
    -n $Namespace --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-datasources `
    --from-file=datasource.yml="$RootDir\monitoring\grafana\provisioning\datasources\datasource.yml" `
    -n $Namespace --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-dashboard-providers `
    --from-file=dashboard.yml="$RootDir\monitoring\grafana\provisioning\dashboards\dashboard.yml" `
    -n $Namespace --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-dashboards `
    --from-file=cloudcommerce-dashboard.json="$RootDir\monitoring\grafana\dashboards\cloudcommerce-dashboard.json" `
    -n $Namespace --dry-run=client -o yaml | kubectl apply -f -

Write-Host "5. Desplegando capa de datos (PostgreSQL, Redis, MinIO)..." -ForegroundColor Cyan
kubectl apply -f "$RootDir\k8s\02-data-layer.yaml"
kubectl rollout status statefulset/postgres -n $Namespace --timeout=150s
kubectl rollout status statefulset/redis -n $Namespace --timeout=120s
kubectl rollout status statefulset/minio -n $Namespace --timeout=150s

Write-Host "6. Desplegando API Gateway, microservicios, Spark y observabilidad..." -ForegroundColor Cyan
kubectl apply -f "$RootDir\k8s\03-microservices.yaml"
kubectl apply -f "$RootDir\k8s\04-spark-cluster.yaml"
kubectl apply -f "$RootDir\k8s\05-monitoring.yaml"

Write-Host "7. Esperando disponibilidad de todos los Deployments..." -ForegroundColor Cyan
foreach ($dep in @(
    "api-gateway",
    "orders-api",
    "payment-worker",
    "spark-master",
    "spark-worker",
    "prometheus",
    "grafana"
)) {
    kubectl rollout status deployment/$dep -n $Namespace --timeout=150s
}

Write-Host "`n=== DESPLIEGUE COMPLETADO ===" -ForegroundColor Green
kubectl get pods,svc,pvc -n $Namespace -o wide
