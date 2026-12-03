"""HTTP front door: POST a question, stream progress + answers back over Server-Sent Events."""
import asyncio
import json
import threading
import time
import uuid
from collections import defaultdict, deque
from pathlib import Path

from confluent_kafka import Consumer
from fastapi import FastAPI, Header, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from services.api import access, metrics, wake
from services.common import bus, config

log = bus.setup_logging("api")
app = FastAPI(title="Dynamic Internet-based QA")
producer = bus.make_producer()
STREAM_TIMEOUT_S = 330  # waking the workers adds ~2-3 min (services/sleeper)

# qid -> recent events (so a browser that connects slightly late misses nothing)
history: dict[str, deque] = defaultdict(lambda: deque(maxlen=600))
subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
loop: asyncio.AbstractEventLoop | None = None


def _dispatch(event: dict) -> None:
    qid = event["qid"]
    try:
        metrics.observe(event)
    except Exception:  # metrics must never break answering
        log.exception("metrics failed for %s", event.get("type"))
    history[qid].append(event)
    for q in subscribers.get(qid, ()):
        q.put_nowait(event)


def _consume_events() -> None:
    # Unique group per API pod: every replica sees every event.
    c: Consumer = bus.make_consumer(f"api-{uuid.uuid4().hex[:8]}", [config.T_EVENTS], offset_reset="latest")
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        loop.call_soon_threadsafe(_dispatch, json.loads(msg.value()))


@app.on_event("startup")
async def startup() -> None:
    global loop
    loop = asyncio.get_running_loop()
    threading.Thread(target=_consume_events, daemon=True).start()


class Ask(BaseModel):
    question: str = Field(min_length=1, max_length=500)


def _caller(request: Request, authorization: str | None) -> access.Caller:
    return access.identify(request.client.host if request.client else None,
                           request.headers.get("x-forwarded-for"), authorization)


def _denied(e: access.Denied) -> JSONResponse:
    metrics.DENIED.labels(e.reason).inc()
    return JSONResponse({"error": e.reason, "message": e.message}, status_code=e.status)


@app.get("/api/quota")
def quota(request: Request, authorization: str | None = Header(None)):
    """What the UI needs: may this client ask, how many questions are left, sign-in config."""
    try:
        return {**_caller(request, authorization).public(), "system": wake.state(), "wake_eta_s": wake.WAKE_ETA_S}
    except access.Denied as e:
        return _denied(e)


@app.post("/api/wake")
def wake_up(request: Request, authorization: str | None = Header(None)):
    """The page opened: start the workers if they are asleep. Costs no question."""
    try:
        caller = _caller(request, authorization)
    except access.Denied as e:
        return _denied(e)
    if not caller.region_ok:
        return _denied(access.Denied(403, "region", "Not available in your region."))
    wake.nudge(producer)
    return {"system": wake.state(), "wake_eta_s": wake.WAKE_ETA_S}


@app.post("/api/ask")
def ask(body: Ask, request: Request, authorization: str | None = Header(None)):
    try:
        caller = access.admit(_caller(request, authorization))
    except access.Denied as e:
        return _denied(e)
    qid = uuid.uuid4().hex[:12]
    bus.send(producer, config.T_QUESTIONS, qid,
             {"qid": qid, "question": body.question.strip(), "asked_at": time.time()})
    bus.emit_event(producer, qid, "accepted", question=body.question.strip())
    if (system := wake.state()) != "awake":  # the question waits in Kafka until the workers are up
        bus.emit_event(producer, qid, "waking", system=system, eta_s=wake.WAKE_ETA_S)
    producer.flush(5)  # bounded: with Kafka down the request must not hang (messages stay queued)
    return {"qid": qid, "remaining": caller.remaining}


@app.get("/api/stream/{qid}")
async def stream(qid: str) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue()
    subscribers[qid].add(queue)

    async def gen():
        try:
            for ev in list(history.get(qid, ())):
                yield f"data: {json.dumps(ev)}\n\n"
                if ev["type"] == "final":
                    return
            # Safety net if a stage is down and no one else can answer: never leave the UI waiting.
            deadline = time.time() + STREAM_TIMEOUT_S
            while (left := deadline - time.time()) > 0:
                try:
                    ev = await asyncio.wait_for(queue.get(), timeout=min(15, left))
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                yield f"data: {json.dumps(ev)}\n\n"
                if ev["type"] == "final":
                    return
            timeout_event = {"qid": qid, "type": "final", "ts": time.time(), "sources": [],
                             "answer": "The system didn't answer in time. It may be busy or "
                                       "still starting up, so please try again.",
                             "total_seconds": STREAM_TIMEOUT_S}
            yield f"data: {json.dumps(timeout_event)}\n\n"
        finally:
            subscribers[qid].discard(queue)

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/metrics")
def prometheus_metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/privacy")
def privacy() -> FileResponse:
    return FileResponse(Path(__file__).parent / "static" / "privacy.html")
