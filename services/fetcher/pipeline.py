"""Pure page-processing functions, shared by the plain fetcher and the Spark job.

Chunks are stored per URL (not per question), so a page fetched for one question is
reused by later questions while it is younger than CACHE_TTL_S.
"""
import ctypes
import re
import threading
import time
import uuid
from collections import defaultdict
from urllib.parse import urlparse

import httpx
import trafilatura
from qdrant_client import QdrantClient, models

from services.common import config, llm
from services.fetcher import netguard

# Honest bot identification: Wikimedia (and others) 403 spoofed browser UAs.
UA = ("WebQAStream/0.1 (research/education project; "
      "+https://github.com/Skapis9999/Dynamic-Internet-based-Question-Answering-System) httpx")
# Footnote markers like [17] or [citation needed] would be confused with our own [n] citations.
FOOTNOTE_RE = re.compile(r"\[(?:\d+|[a-z]|citation needed|note \d+|edit)\]", re.IGNORECASE)

# Every request, redirects included, must go to a public address (netguard.py).
_http = httpx.Client(timeout=15, follow_redirects=True, headers={"User-Agent": UA},
                     event_hooks={"request": [netguard.request_hook]})
_qdrant = QdrantClient(url=config.QDRANT_URL, timeout=30)  # default 5 s is too short when the node is busy

CHUNK_CHARS = 1000
OVERLAP_CHARS = 150
MAX_CHUNKS_PER_PAGE = 40
CACHE_TTL_S = 24 * 3600
# 429/503 mean "slow down" everywhere; Wikimedia also uses 403 for that ("robot policy").
# Other sites' 403s are permanent blocks, so retrying them only adds latency.
RETRY_STATUS = {429, 503}
RETRY_403_HOSTS = ("wikipedia.org", "wikimedia.org", "wikidata.org", "wiktionary.org")
RETRY_DELAYS = (1.0, 2.5)
# Parsing a 3 MB page takes ~100 MB and glibc keeps most of it, so bound both page size and
# parallel parsing. Larger pages are truncated: the main text comes first, references last.
MAX_PAGE_BYTES = 4_000_000
# One parse at a time per process: concurrent trafilatura/lxml extraction in threads crashed
# with heap corruption (malloc_consolidate abort) and multiplied peak memory. Downloads stay
# parallel; parsing is CPU-bound under the GIL anyway.
_extract_lock = threading.Lock()
try:  # glibc only (the Linux images); elsewhere freed memory is simply kept
    _malloc_trim = ctypes.CDLL("libc.so.6").malloc_trim
except (OSError, AttributeError):
    _malloc_trim = None

# Politeness: at most 2 concurrent requests per host from one process/executor.
_host_locks: dict[str, threading.Semaphore] = defaultdict(lambda: threading.Semaphore(2))
_host_locks_guard = threading.Lock()


def _host_sem(url: str) -> threading.Semaphore:
    with _host_locks_guard:
        return _host_locks[urlparse(url).netloc]


def ensure_collection() -> None:
    if not _qdrant.collection_exists(config.QDRANT_COLLECTION):
        _qdrant.create_collection(
            config.QDRANT_COLLECTION,
            vectors_config=models.VectorParams(size=config.EMBED_DIM, distance=models.Distance.COSINE),
        )
        _qdrant.create_payload_index(config.QDRANT_COLLECTION, "url", models.PayloadSchemaType.KEYWORD)
        _qdrant.create_payload_index(config.QDRANT_COLLECTION, "fetched_at", models.PayloadSchemaType.FLOAT)


def cached_chunks(url: str) -> int:
    """Number of fresh chunks already stored for this URL (0 = not cached / stale)."""
    flt = models.Filter(must=[
        models.FieldCondition(key="url", match=models.MatchValue(value=url)),
        models.FieldCondition(key="fetched_at", range=models.Range(gte=time.time() - CACHE_TTL_S)),
    ])
    return _qdrant.count(config.QDRANT_COLLECTION, count_filter=flt, exact=True).count


def _read_html(r: httpx.Response) -> str:
    """Body of a streamed response, at most MAX_PAGE_BYTES; non-HTML is rejected unread."""
    r.raise_for_status()
    ctype = r.headers.get("content-type", "html")
    if "html" not in ctype:
        raise ValueError(f"not html: {ctype}")
    body = bytearray()
    for part in r.iter_bytes():
        body += part
        if len(body) >= MAX_PAGE_BYTES:
            break
    return bytes(body[:MAX_PAGE_BYTES]).decode(r.encoding or "utf-8", errors="replace")


def _download(url: str) -> str:
    host = urlparse(url).netloc
    retry = RETRY_STATUS | ({403} if host.endswith(RETRY_403_HOSTS) else set())
    with _host_sem(url):
        for delay in (*RETRY_DELAYS, None):
            with _http.stream("GET", url) as r:
                if r.status_code not in retry or delay is None:
                    return _read_html(r)
            time.sleep(delay)
    raise AssertionError("unreachable")


def fetch_and_extract(url: str) -> tuple[str, str]:
    html = _download(url)
    with _extract_lock:  # one parse, text and title together
        doc = trafilatura.bare_extraction(html, include_comments=False, include_tables=True,
                                          favor_recall=True, with_metadata=True)
        del html
        if _malloc_trim:  # hand the parse's freed memory back to the OS (measured: 400 -> 130 MB)
            _malloc_trim(0)
    text = FOOTNOTE_RE.sub("", (doc.text if doc else None) or "")
    if len(text) < 200:
        raise ValueError("no meaningful text extracted")
    return text, (doc.title or "")


def chunk(text: str) -> list[str]:
    """Paragraph-aware chunks of ~CHUNK_CHARS with a small overlap."""
    paras = [p.strip() for p in re.split(r"\n\s*\n|\n", text) if p.strip()]
    chunks, cur = [], ""
    for p in paras:
        if cur and len(cur) + len(p) + 1 > CHUNK_CHARS:
            chunks.append(cur)
            cur = cur[-OVERLAP_CHARS:] + " " + p
        else:
            cur = f"{cur}\n{p}" if cur else p
        while len(cur) > CHUNK_CHARS * 1.5:  # very long paragraph: hard split
            chunks.append(cur[:CHUNK_CHARS])
            cur = cur[CHUNK_CHARS - OVERLAP_CHARS:]
    if cur:
        chunks.append(cur)
    return chunks[:MAX_CHUNKS_PER_PAGE]


def embed_and_store(url: str, title: str, chunks: list[str]) -> int:
    if not chunks:
        return 0
    vectors = llm.embed(chunks, task="document")
    # Drop an older version of this page first (it may have had more chunks).
    _qdrant.delete(config.QDRANT_COLLECTION, points_selector=models.FilterSelector(filter=models.Filter(
        must=[models.FieldCondition(key="url", match=models.MatchValue(value=url))])))
    now = time.time()
    _qdrant.upsert(config.QDRANT_COLLECTION, points=[
        models.PointStruct(
            id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"{url}|{i}")),
            vector=v,
            payload={"url": url, "title": title, "idx": i, "text": c, "fetched_at": now},
        )
        for i, (c, v) in enumerate(zip(chunks, vectors))
    ])
    return len(chunks)


def process_url(url: str, title_hint: str = "") -> dict:
    """Full stage for one URL. Never raises: returns n_chunks, error, cached, seconds."""
    t0 = time.time()
    n, err, cached = 0, None, False
    fetch_s = embed_s = None
    try:
        n = cached_chunks(url)
        if n:
            cached = True
        else:
            t1 = time.time()
            text, title = fetch_and_extract(url)
            t2 = time.time()
            fetch_s = round(t2 - t1, 3)
            n = embed_and_store(url, title or title_hint, chunk(text))
            embed_s = round(time.time() - t2, 3)
    except Exception as e:
        err = f"{type(e).__name__}: {e}"[:300]
    return {"n_chunks": n, "error": err, "cached": cached, "seconds": round(time.time() - t0, 2),
            "fetch_seconds": fetch_s, "embed_seconds": embed_s}
