"""Hibernation state machine (services/sleeper) with a fake Kubernetes API, and the answerer's
deadline when the first page arrives late because the workers were waking up."""
import importlib

import pytest


class FakeKube:
    def __init__(self, paused=False):
        self.patches = []
        self.paused = paused
        self.ready = {"searcher": 1, "answerer": 1}
        self.executors = ["Running"]

    def get(self, path):
        if "/scaledobjects/" in path:
            return {"metadata": {"annotations": {"autoscaling.keda.sh/paused-replicas": "0"} if self.paused else {}}}
        if "/deployments/" in path:
            return {"status": {"readyReplicas": self.ready[path.rsplit("/", 1)[1]]}}
        if "/pods" in path:
            return {"items": [{"status": {"phase": p}} for p in self.executors]}
        raise AssertionError(path)

    def patch(self, path, body):
        self.patches.append((path, body))


class Clock:
    t = 1000.0

    def __call__(self):
        return self.t


@pytest.fixture
def mod(monkeypatch):
    monkeypatch.setenv("SLEEP_AFTER_S", "600")
    monkeypatch.setenv("SLEEP_DEPLOYMENTS", "grafana,searxng")
    monkeypatch.setenv("SLEEP_SCALEDOBJECTS", "searcher,answerer")
    monkeypatch.setenv("SLEEP_SPARKAPPS", "wqa-fetcher")
    from services.sleeper import main
    return importlib.reload(main)


def test_sleeps_after_quiet_period(mod):
    kube, clock = FakeKube(), Clock()
    s = mod.Sleeper(kube, now=clock)
    assert s.state == "awake"
    clock.t += 599
    s.tick()
    assert s.state == "awake" and not kube.patches
    clock.t += 10
    s.tick()
    assert s.state == "asleep"
    bodies = {p: b for p, b in kube.patches}
    assert any(p.endswith("/deployments/grafana/scale") and b == {"spec": {"replicas": 0}} for p, b in kube.patches)
    assert bodies["/apis/keda.sh/v1alpha1/namespaces/{ns}/scaledobjects/searcher"] == \
        {"metadata": {"annotations": {"autoscaling.keda.sh/paused-replicas": "0"}}}
    assert bodies["/apis/sparkoperator.k8s.io/v1beta2/namespaces/{ns}/sparkapplications/wqa-fetcher"] == \
        {"spec": {"suspend": True}}


def test_activity_wakes_and_spark_starts_first(mod):
    kube, clock = FakeKube(paused=True), Clock()
    s = mod.Sleeper(kube, now=clock)
    assert s.state == "asleep"
    s.activity("questions", {})
    assert s.state == "waking"
    assert kube.patches[0] == ("/apis/sparkoperator.k8s.io/v1beta2/namespaces/{ns}/sparkapplications/wqa-fetcher",
                               {"spec": {"suspend": False}})
    assert ("/apis/keda.sh/v1alpha1/namespaces/{ns}/scaledobjects/answerer",
            {"metadata": {"annotations": {"autoscaling.keda.sh/paused-replicas": None}}}) in kube.patches


def test_waking_until_workers_and_executor_run(mod):
    kube, clock = FakeKube(paused=True), Clock()
    s = mod.Sleeper(kube, now=clock)
    s.activity()
    kube.ready["answerer"] = 0
    clock.t += 10
    s.tick()
    assert s.state == "waking"
    kube.ready["answerer"], kube.executors = 1, ["Pending"]
    clock.t += 10
    s.tick()
    assert s.state == "waking"
    kube.executors = ["Running"]
    clock.t += 10
    s.tick()
    assert s.state == "awake"


def test_activity_while_awake_postpones_sleep(mod):
    kube, clock = FakeKube(), Clock()
    s = mod.Sleeper(kube, now=clock)
    clock.t += 500
    s.activity()
    clock.t += 500
    s.tick()
    assert s.state == "awake" and not kube.patches


# ---- answerer deadline ------------------------------------------------------------------------

@pytest.fixture
def Q():
    from services.answerer.main import Q
    return Q


def test_deadline_counts_from_question_when_warm(Q):
    q = Q(question="x", expected=8, asked_at=100.0, seen_at=101.0, first_page_at=108.0)
    assert not q.timed_out(139.0)
    assert q.timed_out(141.0)            # ANSWER_DEADLINE_S = 40 after the question


def test_deadline_counts_from_first_page_after_wake(Q):
    # Asked while asleep; the first page arrives 150 s later: the full fetch window still applies.
    q = Q(question="x", expected=8, asked_at=100.0, seen_at=200.0, first_page_at=250.0)
    assert not q.timed_out(270.0)        # 250 - 15 + 40 = 275
    assert q.timed_out(276.0)


def test_no_page_at_all(Q):
    q = Q(question="x", expected=8, asked_at=100.0, seen_at=100.0)
    assert not q.timed_out(279.0)
    assert q.timed_out(281.0)            # NO_PAGE_WAIT_S = 180
