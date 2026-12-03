"""Hibernation: scale the workers to zero after a quiet period, and wake them on demand.

Asleep, only the stateful core keeps running: Kafka, Qdrant, Redis, the operators and this pod.
So waking takes a couple of minutes (no Kafka restart) and nothing is lost: a question asked while
asleep waits in Kafka and is answered once the workers are up.

Activity = a message on "questions" (someone asked) or "wake" (someone opened the page; the API
sends it). After SLEEP_AFTER_S without activity:
  - Deployments in SLEEP_DEPLOYMENTS go to 0 replicas (monitoring, SearXNG, the admin api),
  - KEDA ScaledObjects in SLEEP_SCALEDOBJECTS are paused at 0 replicas (searcher, answerer),
  - SparkApplications in SLEEP_SPARKAPPS are suspended (the Spark Operator stops driver and executors).
Waking undoes it in reverse, Spark first (slowest to start). The state goes to Redis (config.STATE_KEY)
for the web page: asleep, waking (until searcher, answerer and a Spark executor run) or awake.
Kubernetes API through the pod's service account; RBAC in k8s/overlays/gke/sleeper.yaml.
"""
import json
import os
import time
from pathlib import Path

import httpx

from services.common import bus, config

log = bus.setup_logging("sleeper")

SLEEP_AFTER_S = float(os.getenv("SLEEP_AFTER_S", "1200"))
DEPLOYMENTS = [x for x in os.getenv("SLEEP_DEPLOYMENTS", "").split(",") if x]
SCALED_OBJECTS = [x for x in os.getenv("SLEEP_SCALEDOBJECTS", "").split(",") if x]
SPARK_APPS = [x for x in os.getenv("SLEEP_SPARKAPPS", "").split(",") if x]
REDIS_URL = os.getenv("REDIS_URL", "")
PAUSE = "autoscaling.keda.sh/paused-replicas"
CHECK_EVERY_S = 5.0
SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")


class Kube:
    """The few Kubernetes API calls we need, as JSON merge patches."""

    def __init__(self, base: str = "https://kubernetes.default.svc", sa: Path = SA):
        self.sa = sa
        self.ns = (sa / "namespace").read_text().strip()
        self.http = httpx.Client(base_url=base, verify=str(sa / "ca.crt"), timeout=15)

    def _headers(self) -> dict:  # projected tokens rotate: read it every time
        return {"Authorization": f"Bearer {(self.sa / 'token').read_text().strip()}",
                "Content-Type": "application/merge-patch+json"}

    def get(self, path: str) -> dict:
        r = self.http.get(path.format(ns=self.ns), headers=self._headers())
        r.raise_for_status()
        return r.json()

    def patch(self, path: str, body: dict) -> None:
        r = self.http.patch(path.format(ns=self.ns), headers=self._headers(), content=json.dumps(body))
        r.raise_for_status()


DEPLOY = "/apis/apps/v1/namespaces/{ns}/deployments/"
SCALED = "/apis/keda.sh/v1alpha1/namespaces/{ns}/scaledobjects/"
SPARK = "/apis/sparkoperator.k8s.io/v1beta2/namespaces/{ns}/sparkapplications/"
PODS = "/api/v1/namespaces/{ns}/pods"


class Sleeper:
    def __init__(self, kube, now=time.time):
        self.kube, self.now = kube, now
        self.last_activity = now()
        self.last_check = 0.0
        self.woke_at = self.last_activity
        self.state = self.detect()
        log.info("starting %s; sleep after %.0f s without activity", self.state, SLEEP_AFTER_S)

    def detect(self) -> str:
        if not SCALED_OBJECTS:
            return "awake"
        ann = self.kube.get(SCALED + SCALED_OBJECTS[0])["metadata"].get("annotations") or {}
        return "asleep" if PAUSE in ann else ("awake" if self.ready() else "waking")

    def ready(self) -> bool:
        for d in SCALED_OBJECTS:  # each ScaledObject targets the Deployment of the same name
            if not self.kube.get(DEPLOY + d).get("status", {}).get("readyReplicas"):
                return False
        for app in SPARK_APPS:
            sel = f"spark-role=executor,sparkoperator.k8s.io/app-name={app}"
            pods = self.kube.get(PODS + f"?labelSelector={sel}")["items"]
            if not any(p.get("status", {}).get("phase") == "Running" for p in pods):
                return False
        return True

    def sleep(self) -> None:
        log.info("no activity for %.0f s: going to sleep", self.now() - self.last_activity)
        for d in DEPLOYMENTS:
            self.kube.patch(DEPLOY + d + "/scale", {"spec": {"replicas": 0}})
        for s in SCALED_OBJECTS:
            self.kube.patch(SCALED + s, {"metadata": {"annotations": {PAUSE: "0"}}})
        for app in SPARK_APPS:
            self.kube.patch(SPARK + app, {"spec": {"suspend": True}})
        self.state = "asleep"

    def wake(self) -> None:
        log.info("activity while asleep: waking up")
        for app in SPARK_APPS:
            self.kube.patch(SPARK + app, {"spec": {"suspend": False}})
        for s in SCALED_OBJECTS:
            self.kube.patch(SCALED + s, {"metadata": {"annotations": {PAUSE: None}}})  # KEDA scales to min
        for d in DEPLOYMENTS:
            self.kube.patch(DEPLOY + d + "/scale", {"spec": {"replicas": 1}})
        self.state = "waking"
        self.woke_at = self.now()

    def activity(self, *_) -> None:
        self.last_activity = self.now()
        if self.state == "asleep":
            self.wake()

    def tick(self) -> None:
        now = self.now()
        if now - self.last_check < CHECK_EVERY_S:
            return
        self.last_check = now
        if self.state == "waking" and self.ready():
            log.info("awake after %.0f s", now - self.woke_at)
            self.state = "awake"
        elif self.state != "asleep" and now - self.last_activity > SLEEP_AFTER_S:
            self.sleep()


def main() -> None:
    import redis
    sleeper = Sleeper(Kube())
    r = redis.Redis.from_url(REDIS_URL, socket_timeout=2, socket_connect_timeout=2) if REDIS_URL else None

    def idle() -> None:
        sleeper.tick()
        if r is not None:
            try:  # short expiry: if this pod is gone the page doesn't claim "asleep" forever
                r.set(config.STATE_KEY, sleeper.state, ex=60)
            except redis.RedisError as e:
                log.warning("redis: %s", e)

    consumer = bus.make_consumer("sleeper", [config.T_QUESTIONS, config.T_WAKE], offset_reset="latest")
    bus.run_loop(consumer, sleeper.activity, idle=idle)


if __name__ == "__main__":
    main()
