# Open the app and monitoring UIs: port-forwards to localhost only, until you press Ctrl+C.
#   App         http://localhost:8000
#   Grafana     http://localhost:3000
#   Kafka UI    http://localhost:8081
#   Prometheus  http://localhost:9090
#   Spark UI    http://localhost:4040
#   .\scripts\ui.ps1          local Docker Desktop cluster
#   .\scripts\ui.ps1 -Cloud   the GKE cluster ("App" is then the admin api, without quotas).
#                            While it hibernates the dashboards are scaled to 0: open the site first to wake it.
param([switch]$Cloud)
$ctx = "docker-desktop"
if ($Cloud) {
    $ctx = "gke_web-qa-stream-nl_europe-west4_wqa"
    $env:PATH = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin;$env:PATH"   # GKE auth plugin
}
$forwards = @(
    @("svc/api", "8000:8000"),
    @("svc/grafana", "3000:3000"),
    @("svc/kafka-ui", "8081:8080"),
    @("svc/prometheus", "9090:9090"),
    @("svc/spark-ui", "4040:4040")
)
$jobs = foreach ($f in $forwards) {
    Start-Process kubectl -ArgumentList "--context", $ctx, "-n", "wqa", "port-forward", $f[0], $f[1] -NoNewWindow -PassThru
}
Write-Host "App http://localhost:8000 | Grafana http://localhost:3000 | Kafka UI http://localhost:8081 | Prometheus http://localhost:9090 | Spark UI http://localhost:4040"
Write-Host "Press Ctrl+C to stop."
try { $jobs | Wait-Process } finally { $jobs | Stop-Process -ErrorAction SilentlyContinue }
