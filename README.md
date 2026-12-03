# Dynamic Internet-based Question-Answering System

Ask a question; the system searches the live web, reads the pages in parallel, and answers with
citations. A streaming, Kubernetes-native rebuild of my diploma thesis
([Skapis9999/DiplomaThesis](https://github.com/Skapis9999/DiplomaThesis)), using Kafka, Spark and Qdrant.
It runs on a local LLM (qwen3:8b on Ollama) at home, or on Claude in the cloud.

- **Live demo:** https://wqa-778111795428.europe-west4.run.app, open to visitors in the
  Netherlands and Greece (1 question a day, 3 with Google sign-in). See [Public deployment](#public-deployment-google-cloud).
- **Project write-up:** https://skapis9999.github.io/projects/streaming-qa.html
- **Latest evaluation:** 86% of final answers correct (LLM-graded) on the 49 thesis questions, median 21.1 s.

## Architecture

```
Browser ──POST /api/ask──► api ──► [questions]
   ▲                                   │
   │ SSE                               ▼
   │                         searcher: LLM writes search queries → Tavily (SearXNG fallback) → top URLs
   │                                   │  one message per URL, keyed by URL
   │                                   ▼
   │                                [urls]  (3 partitions)
   │                                   │
   │              Spark Structured Streaming (driver + 2 executor pods on k8s):
   │                         fetch → trafilatura → chunk → embed → Qdrant
   │                                   │
   │                                   ▼
   │                            [chunks-ready]
   │                                   │
   │                         answerer: retrieve top-k → LLM answer w/ [n] citations
   │                                   │   "fast" after first page, "final" when all done
   └────────── [events] ◄──────────────┘   (every stage reports progress here)
```

| Component | Role | Thesis equivalent |
|---|---|---|
| `searcher` | LLM query planning + Tavily search (SearXNG fallback) | `findImportantWord` + `googlesearch` |
| `spark-fetcher` | Spark Structured Streaming: page → clean text → chunks → vectors | `htmlToText` + `buildEncyclopaedia` (with `parallel = False`) |
| Qdrant | vector store | Elasticsearch (Haystack) |
| `answerer` | RAG with qwen3:8b (local) or Claude Haiku (cloud), fast + final answers | extractive QA, stage2 / stage3 |
| Kafka | decouples every stage, gives parallelism | (sequential Python calls) |

## Running locally

Prerequisites: Docker Desktop with Kubernetes enabled (WSL 2.5+ so the VM uses cgroup v2),
Helm (`winget install Helm.Helm`), and Ollama on the host with these models:

```powershell
ollama pull qwen3:8b
ollama pull qwen3-embedding:0.6b
.\scripts\install-operators.ps1   # once: Strimzi, Spark Operator, KEDA
.\scripts\deploy.ps1              # build images + apply k8s/base
.\scripts\ui.ps1                  # port-forwards; keep it running
```

Then open http://localhost:8000. The API has no login, so it is only reachable from this machine
(ClusterIP + port-forward), not from the local network.

Search uses [Tavily](https://tavily.com) when a key is set, and SearXNG otherwise (or when Tavily
fails or its credits run out). The key lives in a Secret, never in the repo:

```powershell
kubectl -n wqa create secret generic wqa-secrets --from-literal=TAVILY_API_KEY=tvly-...
kubectl -n wqa rollout restart deployment searcher
```

The free plan has 1000 credits a month; each question uses 3 (one per search query).

Useful commands:

```powershell
kubectl -n wqa get pods
kubectl -n wqa logs -f deploy/answerer
kubectl -n wqa exec wqa-dual-role-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events
```

## Operators

| Operator | Manages | Resources in this repo |
|---|---|---|
| [Strimzi](https://strimzi.io) 1.3.0 | Kafka 4.2.2 (KRaft, single node) and its topics | `Kafka`, `KafkaNodePool`, `KafkaTopic` in `k8s/base/kafka.yaml` |
| [Spark Operator](https://github.com/kubeflow/spark-operator) 2.5.2 | Submitting and restarting the streaming job | `SparkApplication` in `k8s/base/spark.yaml` |
| [KEDA](https://keda.sh) 2.21.0 | Scaling `searcher` and `answerer` (1-3 replicas) on Kafka consumer lag | `ScaledObject` in `k8s/base/autoscaling.yaml` |

```powershell
kubectl -n wqa get kafka,kafkatopics,sparkapplication,scaledobject,hpa
```

## Spark on Kubernetes

The Spark Operator submits `wqa-fetcher` in cluster mode and resubmits it if it ever stops
(`restartPolicy: Always`). The driver asks the Kubernetes API for executor pods
(`wqa-fetcher-*-exec-N`) and removes them when it stops. Each micro-batch of URLs is spread over the executors, which share the same
`services/fetcher/pipeline.py` code as the plain-Python fetcher.

Executors produce each URL's result to Kafka as soon as it is done, instead of using Spark's
Kafka sink: the sink writes only when the whole micro-batch finishes, which made every page
(and the fast answer) wait for the slowest page.

Pages are cached in Qdrant by URL for 24 h, so a page fetched for one question is reused by the next.

```powershell
kubectl -n wqa port-forward svc/spark-ui 4040:4040     # Spark UI → http://localhost:4040
kubectl -n wqa logs -f deploy/spark-fetcher
```

To compare engines, swap them (never run both, or every URL is processed twice):

```powershell
kubectl -n wqa patch sparkapplication wqa-fetcher --type merge -p '{"spec":{"suspend":true}}'
kubectl -n wqa scale deploy/fetcher --replicas=3
```

## Public deployment (Google Cloud)

The public version runs in project `web-qa-stream-nl`, region europe-west4 (Netherlands):

```
browser ──HTTPS──> Cloud Run: API + web page (wqa-778111795428.europe-west4.run.app)
                      │  private network (Direct VPC egress, subnet wqa-ew4)
                      v
           internal load balancers ──> GKE Autopilot: Kafka, Redis, Spark, Qdrant, searcher,
                                       answerer, SearXNG, Prometheus/Grafana (one Spot node)
answers: Claude Haiku (Anthropic API)   embeddings: Vertex AI text-multilingual-embedding-002
```

- Only visitors from the Netherlands and Greece can ask (IP ranges from DB-IP Lite, `services/api/access.py`).
  Without sign-in 1 question a day per address, with Google sign-in 3 a day per account; counters in Redis.
- Kafka and Redis are reachable only from the `wqa-ew4` subnet, not from the internet.
- **Hibernation** (`services/sleeper`): after 20 minutes without questions or visitors, the workers scale
  to zero (KEDA ScaledObjects paused at 0, the SparkApplication suspended, monitoring and SearXNG at 0).
  Kafka, Qdrant, Redis and the operators keep running, so nothing is lost and waking is quick. Opening
  the page wakes the system while the visitor types; a question asked meanwhile waits in Kafka, and the
  page says the system is waking up.
- **One node.** A free-trial project may use 12 vCPUs and 250 GB of SSD, so a custom compute class
  (`k8s/overlays/gke/computeclass.yaml`) puts everything on one e2-standard-4 Spot machine with a 30 GB
  boot disk. To fit Autopilot's 32 pods per node, pods reserve 256 MiB of local disk instead of 1 GiB,
  Spark pods reserve half a vCPU, searcher/answerer scale to 2, and the view-only tools (Grafana,
  Kafka UI, kube-state-metrics, the admin api) stay off until `.\scripts\ui.ps1 -Cloud` starts them.
- The in-cluster `api` (no quotas) stays for the eval and tests, reachable only with cluster credentials:
  `.\scripts\ui.ps1 -Cloud` starts it and forwards it to http://localhost:8000.
- Pods call Vertex AI with Workload Identity (no key files). The Anthropic and Tavily keys are Kubernetes
  Secrets copied from the local cluster by the deploy script, never in the repo.

```powershell
.\scripts\gcp-setup.ps1              # one-time, free: APIs, network, image registry, service accounts
.\scripts\gcp-setup.ps1 -Cluster     # creates the GKE Autopilot cluster: billing starts here
.\scripts\gcp-deploy.ps1 -Operators  # first deploy; later just .\scripts\gcp-deploy.ps1
```

Images are built on Cloud Build (`cloudbuild.yaml`), not locally. The GKE manifests are the local ones plus
the overlay in `k8s/overlays/gke`. To stop paying, delete the cluster and the service:

```powershell
gcloud container clusters delete wqa --region europe-west4 --project web-qa-stream-nl
gcloud run services delete wqa --region europe-west4 --project web-qa-stream-nl
```

## Evaluation

`python eval/run_eval.py` replays the 49 questions from the thesis and grades the final answers
with qwen3:8b against reference answers (`eval/questions.json`). Latest run (2026-12-03, after the
Spark executor memory fix; `eval/results/20261203-184337.md`):

| | correct | correct + ½ partial |
|---|---|---|
| all 49 | 86% | 88% |
| factual (26) | 81% | 85% |
| open (17) | 94% | 94% |
| time-sensitive (5) | 80% | 80% |

Fast answer median 14.6 s; final answer median 21.1 s, p90 27.4 s after submitting the question.
28% of pages failed to fetch (SearXNG run; Tavily not evaluated yet). First run (2026-11-03): 84%, median 20.3 s.

Caveats: the judge is the same small model that writes the answers, and a manual check found it
marked at least two correct answers wrong (it trusts its outdated knowledge over the reference).
The thesis measured the share of all *candidate* answers that were correct (best ~46-48%); this
grades the single final answer, so the numbers are related but not directly comparable.

## Roadmap

- [x] **Phase 0**: end-to-end pipeline on k8s with plain Python workers
- [x] **Phase 1**: replace the fetcher with Spark Structured Streaming
- [x] **Phase 2**: URL cache, per-domain rate limiting, ambiguity handling, streaming tokens, evaluation on the thesis questions
- [x] **Phase 3**: Strimzi (Kafka operator), Spark Operator, KEDA autoscaling on consumer lag
- [x] **Phase 4**: Prometheus/Grafana, Kafka UI
- [x] Unified search API (Tavily), SearXNG as fallback
- [x] **Phase 5**: public demo on Google Cloud (Cloud Run + GKE Autopilot, Claude, NL/GR only, daily quotas, hibernation)
- [ ] Reranking of retrieved chunks; evaluation with Tavily
