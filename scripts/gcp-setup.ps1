# One-time Google Cloud setup for the public deployment (project web-qa-stream-nl, europe-west4).
#   .\scripts\gcp-setup.ps1            the free parts: APIs, network, image registry, service accounts, permissions
#   .\scripts\gcp-setup.ps1 -Cluster   also creates the GKE Autopilot cluster: from then on it costs money
# Safe to re-run: what exists is kept. Then deploy with .\scripts\gcp-deploy.ps1 -Operators.
param([switch]$Cluster)
$ErrorActionPreference = "Continue"
$P = "web-qa-stream-nl"; $NUM = "778111795428"; $R = "europe-west4"
$SDK = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin"
$env:PATH = "$SDK;$env:PATH"   # gcloud, and gke-gcloud-auth-plugin, which kubectl needs for GKE

# Always name the project (and never call these helpers gc/gcloud: gc is PowerShell's Get-Content alias): gcloud's default project here is a different one.
function Invoke-Gcloud { & gcloud.cmd @args --project $P --quiet; if ($LASTEXITCODE -ne 0) { throw "gcloud $($args -join ' ') failed" } }
function Test-Gcloud { & gcloud.cmd @args --project $P --quiet *> $null; return ($LASTEXITCODE -eq 0) }
function Grant-Role($member, $role) {
    Invoke-Gcloud projects add-iam-policy-binding $P --member=$member --role=$role --condition=None --format=none
}

Write-Host "== APIs"
Invoke-Gcloud services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com `
    cloudbuild.googleapis.com run.googleapis.com aiplatform.googleapis.com

Write-Host "== Network wqa (GKE nodes and Cloud Run's private egress share subnet 10.10.0.0/20)"
if (-not (Test-Gcloud compute networks describe wqa)) { Invoke-Gcloud compute networks create wqa --subnet-mode=custom }
if (-not (Test-Gcloud compute networks subnets describe wqa-ew4 --region=$R)) {
    Invoke-Gcloud compute networks subnets create wqa-ew4 --network=wqa --region=$R --range=10.10.0.0/20 `
        --enable-private-ip-google-access
}

Write-Host "== Artifact Registry wqa"
if (-not (Test-Gcloud artifacts repositories describe wqa --location=$R)) {
    Invoke-Gcloud artifacts repositories create wqa --repository-format=docker --location=$R --description="web-qa-stream images"
}

Write-Host "== Service accounts and permissions"
# In this organization new service accounts get no roles automatically: grant exactly what's needed.
if (-not (Test-Gcloud iam service-accounts describe "wqa-nodes@$P.iam.gserviceaccount.com")) {
    Invoke-Gcloud iam service-accounts create wqa-nodes --display-name="GKE nodes (wqa)"
}
if (-not (Test-Gcloud iam service-accounts describe "wqa-run@$P.iam.gserviceaccount.com")) {
    Invoke-Gcloud iam service-accounts create wqa-run --display-name="Cloud Run API (wqa), no roles"
}
$nodes = "serviceAccount:wqa-nodes@$P.iam.gserviceaccount.com"
Grant-Role $nodes roles/container.defaultNodeServiceAccount   # logs and metrics
Grant-Role $nodes roles/artifactregistry.reader               # pull our images
# Cloud Build runs as the Compute Engine default service account in new projects.
$build = "serviceAccount:$NUM-compute@developer.gserviceaccount.com"
Grant-Role $build roles/storage.objectViewer      # read the uploaded source
Grant-Role $build roles/logging.logWriter         # build logs
Grant-Role $build roles/artifactregistry.writer   # push the images

if (-not (Test-Path "$SDK\gke-gcloud-auth-plugin.exe")) {
    Write-Host "== kubectl plugin for GKE"
    # Non-interactive installs need gcloud's bundled Python copied out of the SDK first.
    $env:CLOUDSDK_PYTHON = "$(& gcloud.cmd components copy-bundled-python)".Trim()
    & gcloud.cmd components install gke-gcloud-auth-plugin --quiet
}

if ($Cluster) {
    Write-Host "== GKE Autopilot cluster wqa (5-10 minutes)"
    if (-not (Test-Gcloud container clusters describe wqa --region=$R)) {
        Invoke-Gcloud container clusters create-auto wqa --region=$R --network=wqa --subnetwork=wqa-ew4 `
            --service-account="wqa-nodes@$P.iam.gserviceaccount.com" --release-channel=regular
    }
    Invoke-Gcloud container clusters get-credentials wqa --region=$R
    # Pods in namespace wqa may call Vertex AI (embeddings) as themselves: Workload Identity, no key files.
    Grant-Role "principalSet://iam.googleapis.com/projects/$NUM/locations/global/workloadIdentityPools/$P.svc.id.goog/namespace/wqa" `
        roles/aiplatform.user
    Write-Host "`nCluster ready: kubectl context gke_${P}_${R}_wqa. Next: .\scripts\gcp-deploy.ps1 -Operators"
} else {
    Write-Host "`nFree setup done. The cluster (billed) is created with: .\scripts\gcp-setup.ps1 -Cluster"
}
