# Open the app and monitoring UIs: port-forwards to localhost only, until you press Ctrl+C.
#   App         http://localhost:8000
#   Grafana     http://localhost:3000
#   Kafka UI    http://localhost:8081
#   Prometheus  http://localhost:9090
#   Spark UI    http://localhost:4040
#   .\scripts\ui.ps1          local Docker Desktop cluster
#   .\scripts\ui.ps1 -Cloud   the GKE cluster ("App" is then the admin api, without quotas).
#                            The view-only tools are off on GKE (one node, max 32 pods): this starts them
#                            and stops them again on Ctrl+C. Prometheus and Spark run only while the system
#                            is awake: open the site first to wake it.
param([switch]$Cloud)
$ctx = "docker-desktop"
$viewers = "grafana", "kafka-ui", "kube-state-metrics", "api"
if ($Cloud) {
    $ctx = "gke_web-qa-stream-nl_europe-west4_wqa"
    $env:PATH = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin;$env:PATH"   # GKE auth plugin
    foreach ($d in $viewers) { kubectl --context $ctx -n wqa scale deploy $d --replicas=1 | Out-Null }
    foreach ($d in $viewers) { kubectl --context $ctx -n wqa rollout status deploy $d --timeout=180s | Out-Null }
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
try { $jobs | Wait-Process } finally {
    $jobs | Stop-Process -ErrorAction SilentlyContinue
    if ($Cloud) { foreach ($d in $viewers) { kubectl --context $ctx -n wqa scale deploy $d --replicas=0 | Out-Null } }
}
