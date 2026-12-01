param(
    [string]$Namespace = "cloudcommerce"
)

$ErrorActionPreference = "Stop"

$masterPod = kubectl get pods -n $Namespace -l app=spark-master -o jsonpath="{.items[0].metadata.name}"
if (-not $masterPod) {
    throw "No se encontro el pod spark-master en el namespace $Namespace"
}

Write-Host "Ejecutando spark-submit en $masterPod contra clúster Master + 2 Workers..." -ForegroundColor Cyan
kubectl exec -n $Namespace $masterPod -- /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --deploy-mode client `
    --conf spark.driver.host=spark-master `
    --conf spark.driver.bindAddress=0.0.0.0 `
    --conf spark.driver.port=7078 `
    --conf spark.driver.blockManager.port=7079 `
    /opt/spark-jobs/analyze_orders.py
