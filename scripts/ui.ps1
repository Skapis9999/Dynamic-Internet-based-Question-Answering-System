# Open the app and monitoring UIs: port-forwards to localhost only, until you press Ctrl+C.
#   App         http://localhost:8000
#   Grafana     http://localhost:3000
#   Kafka UI    http://localhost:8081
#   Prometheus  http://localhost:9090
#   Spark UI    http://localhost:4040
$forwards = @(
    @("svc/api", "8000:8000"),
    @("svc/grafana", "3000:3000"),
    @("svc/kafka-ui", "8081:8080"),
    @("svc/prometheus", "9090:9090"),
    @("svc/spark-ui", "4040:4040")
)
$jobs = foreach ($f in $forwards) {
    Start-Process kubectl -ArgumentList "-n", "wqa", "port-forward", $f[0], $f[1] -NoNewWindow -PassThru
}
Write-Host "App http://localhost:8000 | Grafana http://localhost:3000 | Kafka UI http://localhost:8081 | Prometheus http://localhost:9090 | Spark UI http://localhost:4040"
Write-Host "Press Ctrl+C to stop."
try { $jobs | Wait-Process } finally { $jobs | Stop-Process -ErrorAction SilentlyContinue }
