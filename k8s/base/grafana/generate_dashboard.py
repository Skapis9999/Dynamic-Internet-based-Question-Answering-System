"""Generates wqa-pipeline.json. Edit here and re-run: python k8s/base/grafana/generate_dashboard.py"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
next_id = [0]


def panel(title, type_, x, y, w, h, targets, unit="s", desc="", **extra):
    next_id[0] += 1
    fields = {"defaults": {"unit": unit, **extra.pop("defaults", {})}, "overrides": []}
    return {
        "id": next_id[0], "title": title, "description": desc, "type": type_, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h}, "fieldConfig": fields,
        "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": leg,
                     **({"instant": True} if type_ in ("stat", "bargauge") else {})}
                    for i, (e, leg) in enumerate(targets)],
        **extra,
    }


def stat(title, x, y, expr, unit="short", desc="", decimals=None):
    d = {"decimals": decimals} if decimals is not None else {}
    return panel(title, "stat", x, y, 6, 4, [(expr, "")], unit, desc, defaults=d,
                 options={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "none"})


def bars(title, x, y, w, targets, desc=""):
    return panel(title, "bargauge", x, y, w, 8, targets, "s", desc, options={
        "orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
        "reduceOptions": {"calcs": ["lastNotNull"]}}, defaults={"min": 0, "decimals": 1})


def series(title, x, y, targets, unit="s", desc=""):
    return panel(title, "timeseries", x, y, 12, 8, targets, unit, desc,
                 options={"legend": {"displayMode": "list", "placement": "bottom"}},
                 defaults={"custom": {"spanNulls": True, "fillOpacity": 8, "showPoints": "auto"}, "min": 0})


def avg(metric, by):
    return (f"sum by ({by}) (increase({metric}_sum[$__range])) / "
            f"sum by ({by}) (increase({metric}_count[$__range]))")


def quantile(q, metric, label, value, window="10m"):
    return (f'histogram_quantile({q}, sum by (le) '
            f'(rate({metric}_bucket{{{label}="{value}"}}[{window}])))')


panels = [
    stat("Questions", 0, 0, "round(sum(increase(wqa_questions_total[$__range])))"),
    stat("In flight", 6, 0, "sum(wqa_questions_in_flight)"),
    stat("Final answer, average", 12, 0,
         'sum(increase(wqa_answer_seconds_sum{kind="final"}[$__range])) / '
         'sum(increase(wqa_answer_seconds_count{kind="final"}[$__range]))', "s", decimals=1),
    stat("Pages failed", 18, 0,
         'sum(increase(wqa_pages_total{result="failed"}[$__range])) / sum(increase(wqa_pages_total[$__range]))',
         "percentunit", "Blocked or empty pages, as a share of all pages", decimals=0),

    bars("Where the time goes: average per question", 0, 4, 12, [(avg("wqa_stage_seconds", "stage"), "{{stage}}")],
         "plan_queries: LLM writes the searches. search: SearXNG. urls_to_first_page: Spark picks up "
         "the URLs and processes the first page. last_page_to_final: retrieval and LLM after the last page."),
    bars("Page and LLM steps: average", 12, 4, 12, [
        (avg("wqa_page_seconds", "step"), "page {{step}}"),
        (avg("wqa_llm_seconds", "kind"), "LLM answer ({{kind}})"),
    ], "fetch: download + text extraction. embed: embeddings + Qdrant. Pages run in parallel, so these overlap."),

    series("Answer latency", 0, 12, [
        (quantile(0.5, "wqa_answer_seconds", "kind", "fast"), "fast p50"),
        (quantile(0.5, "wqa_answer_seconds", "kind", "final"), "final p50"),
        (quantile(0.9, "wqa_answer_seconds", "kind", "final"), "final p90"),
    ]),
    series("Pages processed per minute", 12, 12,
           [("sum by (result) (rate(wqa_pages_total[5m])) * 60", "{{result}}")], "short"),

    series("Kafka consumer lag", 0, 20,
           [("sum by (consumergroup, topic) (kafka_consumergroup_lag)", "{{consumergroup}} / {{topic}}")], "short",
           "Messages waiting for a consumer group. This is what KEDA scales on."),
    series("Kafka messages per minute", 12, 20, [
        ("sum by (topic) (rate(kafka_topic_partition_current_offset{topic!~\"__.*\"}[5m])) * 60", "{{topic}}"),
    ], "short"),

    series("Worker replicas (KEDA)", 0, 28, [
        ('kube_deployment_status_replicas{deployment=~"searcher|answerer"}', "{{deployment}}"),
    ], "short"),
    series("Spark streaming", 12, 28, [
        ("metrics_wqa_driver_spark_streaming_fetcher_latency_Number / 1000", "batch duration"),
    ], "s", "Duration of the micro-batch that fetches and embeds pages."),
]

dashboard = {
    "uid": "wqa-pipeline", "title": "Web QA pipeline", "tags": ["wqa"], "timezone": "browser",
    "schemaVersion": 39, "editable": False, "refresh": "15s", "time": {"from": "now-1h", "to": "now"},
    "panels": panels,
}
Path(__file__).with_name("wqa-pipeline.json").write_text(json.dumps(dashboard, indent=1) + "\n", encoding="utf-8")
print(f"{len(panels)} panels")
