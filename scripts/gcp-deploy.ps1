# Build and deploy the public version: images on Cloud Build, workers on GKE, the API on Cloud Run.
#   .\scripts\gcp-deploy.ps1 -Operators   first deploy: also installs Strimzi, Spark Operator and KEDA
#   .\scripts\gcp-deploy.ps1              build + deploy
#   .\scripts\gcp-deploy.ps1 -NoBuild     deploy the last built images
# Needs .\scripts\gcp-setup.ps1 -Cluster first. Does not change kubectl's current context.
# The Anthropic and Tavily keys are copied from the local cluster's Secrets; they never touch git.
param([switch]$NoBuild, [switch]$Operators)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$P = "web-qa-stream-nl"; $R = "europe-west4"
$CTX = "gke_${P}_${R}_wqa"
$REPO = "$R-docker.pkg.dev/$P/wqa"
$CLIENT_ID = "778111795428-32ld82cj24d4m3772ablo7ecp9s0uo3v.apps.googleusercontent.com"   # public, not a secret
$SDK = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin"
$env:PATH = "$SDK;$env:PATH"

function Invoke-Gcloud { & gcloud.cmd @args --project $P --quiet; if ($LASTEXITCODE -ne 0) { throw "gcloud $($args -join ' ') failed" } }
function Invoke-Kube { & kubectl --context $CTX @args; if ($LASTEXITCODE -ne 0) { throw "kubectl $($args -join ' ') failed" } }
function Wait-For($what, [scriptblock]$get) {
    for ($i = 0; $i -lt 90; $i++) { $v = & $get; if ($v) { return "$v".Trim() }; Start-Sleep 10 }
    throw "timed out waiting for $what"
}

if (-not $NoBuild) {
    $tag = (git rev-parse --short HEAD).Trim()
    if (git status --porcelain --untracked-files=no) { $tag = "$tag-dirty-$(Get-Date -Format yyyyMMddHHmm)" }
    Write-Host "== Cloud Build: app + spark images, tag $tag (~5 minutes)"
    Invoke-Gcloud builds submit --config=cloudbuild.yaml --substitutions="_TAG=$tag" .
}

if ($Operators) {
    Write-Host "== Operators"
    & .\scripts\install-operators.ps1 -Context $CTX
    # Operators on Spot capacity too (a third of the price; a restarted operator just catches up).
    # A patch file, because Windows PowerShell 5.1 strips the quotes from inline JSON arguments.
    $spot = Join-Path $env:TEMP "wqa-spot-patch.json"
    '{"spec":{"template":{"spec":{"nodeSelector":{"cloud.google.com/compute-class":"wqa-spot"},"terminationGracePeriodSeconds":25}}}}' |
        Set-Content -Encoding ascii $spot
    # 256 MiB of local disk instead of Autopilot's default 1 GiB per pod (see k8s/overlays/gke/kustomization.yaml).
    $disk = Join-Path $env:TEMP "wqa-disk-patch.json"
    '[{"op":"add","path":"/spec/template/spec/containers/0/resources/requests/ephemeral-storage","value":"256Mi"}]' |
        Set-Content -Encoding ascii $disk
    foreach ($ns in "wqa", "spark-operator", "keda") {
        foreach ($d in (kubectl --context $CTX -n $ns get deploy -o name)) {
            if ($ns -eq "wqa" -and $d -notmatch "strimzi") { continue }
            kubectl --context $CTX -n $ns patch $d --type merge --patch-file $spot | Out-Null
            kubectl --context $CTX -n $ns patch $d --type json --patch-file $disk | Out-Null
        }
    }
}

Write-Host "== Secrets"
kubectl --context $CTX create namespace wqa --dry-run=client -o yaml | kubectl --context $CTX apply -f - | Out-Null
foreach ($s in "wqa-anthropic", "wqa-secrets") {
    kubectl --context $CTX -n wqa get secret $s *> $null
    if ($LASTEXITCODE -eq 0) { Write-Host "$s present"; continue }
    $json = kubectl --context docker-desktop -n wqa get secret $s -o json 2>$null
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "$s is missing on GKE and could not be read from the local cluster: create it by hand (README)"
        continue
    }
    $src = ($json | Out-String) | ConvertFrom-Json
    $dst = @{ apiVersion = "v1"; kind = "Secret"; type = $src.type
              metadata = @{ name = $s; namespace = "wqa" }; data = $src.data }
    $dst | ConvertTo-Json -Depth 5 | kubectl --context $CTX apply -f - | Out-Null   # values are never printed
    Write-Host "$s copied from the local cluster"
}

Write-Host "== Kubernetes manifests (k8s/overlays/gke)"
Invoke-Kube apply -k k8s/overlays/gke
if (-not $NoBuild) {
Invoke-Kube -n wqa rollout restart deployment -l part-of=wqa-app
Invoke-Kube -n wqa delete pod -l "spark-role=driver,sparkoperator.k8s.io/app-name=wqa-fetcher" --ignore-not-found
}
Invoke-Kube -n wqa delete pod -l spark-role=executor --field-selector=status.phase=Failed --ignore-not-found
Write-Host "waiting for Kafka (first time: several minutes, Autopilot adds nodes on demand)"
Invoke-Kube -n wqa wait kafka/wqa --for=condition=Ready --timeout=1200s

Write-Host "== Internal addresses for Cloud Run"
$kafka = Wait-For "Kafka's internal load balancer" {
    kubectl --context $CTX -n wqa get kafka wqa -o "jsonpath={.status.listeners[?(@.name=='vpc')].bootstrapServers}" 2>$null }
$redis = Wait-For "Redis's internal load balancer" {
    kubectl --context $CTX -n wqa get svc redis -o "jsonpath={.status.loadBalancer.ingress[0].ip}" 2>$null }
Write-Host "Kafka $kafka, Redis $redis"

Write-Host "== Cloud Run service wqa"
$digest = (& gcloud.cmd artifacts docker images describe "$REPO/app:live" --project $P --format="value(image_summary.digest)").Trim()
# XFF_HOPS=0: Cloud Run's front end appends the caller's address as the last X-Forwarded-For entry.
# A file, not --set-env-vars: gcloud.cmd goes through cmd.exe, which eats the ^ of gcloud's ^;^ delimiter
# syntax (needed for the comma in NL,GR), and the variables arrive merged into two broken ones.
$vars = Join-Path $env:TEMP "wqa-run-env.yaml"
@"
KAFKA_BOOTSTRAP: "$kafka"
REDIS_URL: "redis://${redis}:6379/0"
ACCESS_CONTROL: "on"
GEO_ALLOW_COUNTRIES: "NL,GR"
XFF_HOPS: "0"
GOOGLE_CLIENT_ID: "$CLIENT_ID"
HIBERNATION: "on"
"@ | Set-Content -Encoding ascii $vars
# --no-cpu-throttling: the API's Kafka consumer thread must run between requests.
# Max 2 instances; each one reads every event (own consumer group), so any instance can stream any answer.
Invoke-Gcloud run deploy wqa --region=$R --image="$REPO/app@$digest" --service-account="wqa-run@$P.iam.gserviceaccount.com" `
    --port=8000 --cpu=1 --memory=512Mi --no-cpu-throttling --min-instances=0 --max-instances=2 `
    --concurrency=40 --timeout=360 --network=wqa --subnet=wqa-ew4 --vpc-egress=private-ranges-only `
    --allow-unauthenticated --env-vars-file=$vars
Invoke-Kube -n wqa get pods
$url = (& gcloud.cmd run services describe wqa --region=$R --project $P --format="value(status.url)").Trim()
Write-Host "`nLive at $url"
