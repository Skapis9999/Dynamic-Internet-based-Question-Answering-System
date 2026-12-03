"""Pipeline metrics for Prometheus, derived from the Kafka "events" topic.

Every stage already reports its progress there with timestamps, so one consumer can measure
all of them; Spark executors and short-lived workers don't each need to be scraped.
With several API replicas, each would count every event: aggregate with avg/max, not sum.
"""
import time

from prometheus_client import Counter, Gauge, Histogram

# Seconds, tuned for this pipeline: most stages take 0.1-60 s.
BUCKETS = (0.1, 0.25, 0.5, 1, 2, 3, 5, 8, 12, 16, 20, 25, 30, 40, 60, 90, 120)

STAGE = Histogram("wqa_stage_seconds", "Time between pipeline milestones of one question", ["stage"], buckets=BUCKETS)
PAGE = Histogram("wqa_page_seconds", "Time to process one page", ["step"], buckets=BUCKETS)
ANSWER = Histogram("wqa_answer_seconds", "Time from question to answer", ["kind"], buckets=BUCKETS)
LLM = Histogram("wqa_llm_seconds", "Retrieval + LLM time of one answer", ["kind"], buckets=BUCKETS)
QUESTIONS = Counter("wqa_questions_total", "Questions accepted")
PAGES = Counter("wqa_pages_total", "Pages processed", ["result"])  # ok, cached, failed
ANSWERS = Counter("wqa_answers_total", "Final answers", ["result"])  # ok, empty
DENIED = Counter("wqa_access_denied_total", "Questions refused", ["reason"])  # region, quota, bad_token
IN_FLIGHT = Gauge("wqa_questions_in_flight", "Questions without a final answer yet")

_MAX_TRACKED = 1000
_marks: dict[str, dict[str, float]] = {}  # qid -> stage -> event timestamp


def observe(ev: dict) -> None:
    """Update metrics from one event of the "events" topic."""
    qid, type_, ts = ev["qid"], ev["type"], ev.get("ts", time.time())
    if type_ == "delta":
        return

    if type_ == "accepted":
        QUESTIONS.inc()
        IN_FLIGHT.inc()
        if len(_marks) >= _MAX_TRACKED:  # questions that never finished
            _marks.pop(next(iter(_marks)))
            IN_FLIGHT.dec()
        _marks[qid] = {"accepted": ts}
        return

    marks = _marks.get(qid)
    if marks is None:  # the API restarted mid-question: its timings are unknown
        return
    if type_ == "queries":
        STAGE.labels("plan_queries").observe(ts - marks["accepted"])
        marks["queries"] = ts
    elif type_ == "urls" and "queries" in marks:
        STAGE.labels("search").observe(ts - marks["queries"])
        marks["urls"] = ts
    elif type_ == "page":
        _observe_page(ev, ts, marks)
    elif type_ in ("fast", "final"):
        ANSWER.labels(type_).observe(ts - marks["accepted"])
        if ev.get("llm_seconds") is not None:
            LLM.labels(type_).observe(ev["llm_seconds"])
        if type_ == "final":
            if "last_page" in marks:
                STAGE.labels("last_page_to_final").observe(max(0, ts - marks["last_page"]))
            ANSWERS.labels("ok" if ev.get("sources") else "empty").inc()
            del _marks[qid]
            IN_FLIGHT.dec()


def _observe_page(ev: dict, ts: float, marks: dict[str, float]) -> None:
    if "urls" in marks and "first_page" not in marks:
        marks["first_page"] = ts
        STAGE.labels("urls_to_first_page").observe(ts - marks["urls"])
    marks["last_page"] = ts
    PAGES.labels("failed" if ev.get("error") else "cached" if ev.get("cached") else "ok").inc()
    for step, key in (("fetch", "fetch_seconds"), ("embed", "embed_seconds"), ("total", "seconds")):
        if ev.get(key) is not None:
            PAGE.labels(step).observe(ev[key])
