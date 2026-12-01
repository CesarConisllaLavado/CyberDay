param(
    [string]$Namespace = "cloudcommerce",
    [ValidateSet("api-gateway", "orders-api", "payment-worker", "spark-worker")]
    [string]$TargetApp = "payment-worker"
)

$ErrorActionPreference = "Stop"

Write-Host "=== [ANTES] ESTADO DE PODS ($TargetApp) ===" -ForegroundColor Cyan
kubectl get pods -n $Namespace -l app=$TargetApp -o wide

$podName = kubectl get pods -n $Namespace -l app=$TargetApp -o jsonpath="{.items[0].metadata.name}"
if (-not $podName) {
    throw "No se encontró ningún pod activo para app=$TargetApp"
}

Write-Host "`n=== [DURANTE] ELIMINANDO POD $podName DE FORMA CONTROLADA ===" -ForegroundColor Yellow
$t0 = Get-Date
kubectl delete pod $podName -n $Namespace --wait=false | Out-Null

Start-Sleep -Seconds 2
kubectl get pods -n $Namespace -l app=$TargetApp

Write-Host "`nEsperando recuperación automática del Deployment/$TargetApp..." -ForegroundColor Cyan
kubectl rollout status deployment/$TargetApp -n $Namespace --timeout=120s
$t1 = Get-Date
$recoverySeconds = [math]::Round(($t1 - $t0).TotalSeconds, 2)

Write-Host "`n=== [DESPUES] ESTADO TRAS LA RECUPERACION ===" -ForegroundColor Green
kubectl get pods -n $Namespace -l app=$TargetApp -o wide
Write-Host "Tiempo de recuperación medido (RTO de pod): $recoverySeconds segundos" -ForegroundColor Green
