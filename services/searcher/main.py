"""Stage 1: question -> search queries (LLM) -> Tavily or SearXNG -> one Kafka message per URL.

Successor of the thesis' findImportantWord + searchAuto, with the LLM writing the queries.
"""
import json
import time
from urllib.parse import urldefrag, urlparse

import httpx

from services.common import bus, config, ollama

log = bus.setup_logging("searcher")
http = httpx.Client(timeout=20)

# Domains whose pages are useless as text sources.
SKIP_DOMAINS = ("youtube.com", "facebook.com", "instagram.com", "tiktok.com", "x.com", "twitter.com", "pinterest.")

QUERY_SCHEMA = {
    "type": "object",
    "properties": {"queries": {"type": "array", "items": {"type": "string"}}},
    "required": ["queries"],
}


def plan_queries(question: str) -> list[str]:
    try:
        out = ollama.chat([
            {"role": "system", "content": (
                f"You write web search queries. Given a question, return up to {config.NUM_QUERIES} short, "
                "diverse keyword queries that would find pages containing the answer. JSON only.")},
            {"role": "user", "content": question},
        ], fmt=QUERY_SCHEMA)
        queries = [q.strip() for q in json.loads(out)["queries"] if q.strip()]
    except Exception:
        log.exception("query planning failed, falling back to raw question")
        queries = []
    # Always include the raw question too: it's what the thesis searched with.
    return [question] + [q for q in queries if q.lower() != question.lower()][: config.NUM_QUERIES]


TAVILY_URL = "https://api.tavily.com/search"
# Invalid key (401) or credits used up (432 plan, 433 pay-as-you-go): retrying is pointless for a while.
TAVILY_HARD_ERRORS = {401, 432, 433}
TAVILY_PAUSE_S = 3600
_tavily_paused_until = 0.0


def search_searxng(query: str) -> list[dict]:
    r = http.get(f"{config.SEARXNG_URL}/search", params={"q": query, "format": "json", "language": "en"})
    r.raise_for_status()
    return r.json().get("results", [])


def search_tavily(query: str) -> list[dict]:
    """Basic search: 1 API credit per call."""
    r = http.post(TAVILY_URL, headers={"Authorization": f"Bearer {config.TAVILY_API_KEY}"}, json={
        "query": query, "search_depth": "basic", "max_results": config.TAVILY_MAX_RESULTS,
        "include_answer": False, "include_raw_content": False,
    })
    r.raise_for_status()
    return r.json().get("results", [])


def search(query: str) -> tuple[list[dict], str]:
    """Results ({url, title, ...}) and the provider that gave them."""
    global _tavily_paused_until
    if config.SEARCH_PROVIDER == "tavily" and config.TAVILY_API_KEY and time.time() >= _tavily_paused_until:
        try:
            return search_tavily(query), "tavily"
        except Exception as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            if status in TAVILY_HARD_ERRORS:
                _tavily_paused_until = time.time() + TAVILY_PAUSE_S
                log.error("Tavily refused (HTTP %s): using SearXNG for the next %d s", status, TAVILY_PAUSE_S)
            else:
                log.warning("Tavily failed for %r (%s), falling back to SearXNG", query, e)
    return search_searxng(query), "searxng"


def handle(_topic: str, msg: dict) -> None:
    qid, question = msg["qid"], msg["question"]
    log.info("[%s] %s", qid, question)

    queries = plan_queries(question)
    bus.emit_event(producer, qid, "queries", queries=queries)

    # Round-robin merge across queries so every query contributes its best hits.
    per_query, providers = [], []
    for q in queries:
        try:
            results, provider = search(q)
            per_query.append(results)
            providers.append(provider)
        except Exception as e:
            log.warning("search failed for %r: %s", q, e)
    seen, picked = set(), []
    for rank in range(max((len(r) for r in per_query), default=0)):
        for results in per_query:
            if rank >= len(results) or len(picked) >= config.MAX_URLS:
                continue
            res = results[rank]
            url = urldefrag(res.get("url", ""))[0]
            host = urlparse(url).netloc
            # No host: some engines return broken links like "http:///go/v1/...".
            if not url.startswith("http") or not host or url in seen or any(d in host for d in SKIP_DOMAINS):
                continue
            seen.add(url)
            picked.append({"url": url, "title": res.get("title", "")})

    bus.emit_event(producer, qid, "urls", urls=picked, search=sorted(set(providers)))
    if not picked:
        bus.emit_event(producer, qid, "final", answer="I couldn't find any web pages for this question.", sources=[])
        return

    # Tell the answerer first, on the question's own partition: it starts the deadline, so a
    # question still gets an answer if none of its pages ever come back.
    bus.send(producer, config.T_CHUNKS_READY, qid, {
        "type": "started", "qid": qid, "question": question,
        "expected": len(picked), "asked_at": msg.get("asked_at"),
    })
    for rank, p in enumerate(picked):
        # Keyed by URL (not qid) so the pages of ONE question spread over all
        # partitions -> fetched in parallel by every fetcher replica.
        bus.send(producer, config.T_URLS, p["url"], {
            "qid": qid, "question": question, "url": p["url"], "title": p["title"],
            "rank": rank, "expected": len(picked), "asked_at": msg.get("asked_at"),
        })
    producer.flush()


if __name__ == "__main__":
    producer = bus.make_producer()
    bus.run_loop(bus.make_consumer("searcher", [config.T_QUESTIONS]), handle)
