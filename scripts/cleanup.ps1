param(
    [string]$Namespace = "cloudcommerce"
)

$ErrorActionPreference = "Stop"

Write-Host "Eliminando namespace $Namespace y todos sus recursos (incluyendo PVCs)..." -ForegroundColor Yellow
kubectl delete namespace $Namespace --ignore-not-found=true --wait=true
Write-Host "Entorno limpiado correctamente." -ForegroundColor Green
