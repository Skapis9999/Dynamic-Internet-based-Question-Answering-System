"""Claude chat backend: request shape and response handling, with a fake client (no network)."""
import importlib
from types import SimpleNamespace as NS

import pytest

SCHEMA = {"type": "object", "properties": {"queries": {"type": "array", "items": {"type": "string"}}},
          "required": ["queries"]}


@pytest.fixture
def llm(monkeypatch):
    monkeypatch.setenv("LLM_PROVIDER", "anthropic")
    monkeypatch.setenv("LLM_MODEL", "claude-haiku-5-5")
    monkeypatch.setenv("EMBED_PROVIDER", "ollama")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    from services.common import config, llm as mod
    importlib.reload(config)
    yield importlib.reload(mod)
    monkeypatch.undo()
    importlib.reload(config)
    importlib.reload(mod)


class FakeMessages:
    def __init__(self, response=None, chunks=()):
        self.response, self.chunks, self.calls = response, chunks, []

    def create(self, **kw):
        self.calls.append(kw)
        return self.response

    def stream(self, **kw):
        self.calls.append(kw)
        chunks = self.chunks

        class S:
            text_stream = iter(chunks)
            def __enter__(self): return self
            def __exit__(self, *a): return False
        return S()


MSGS = [{"role": "system", "content": "Be brief."}, {"role": "user", "content": "Hi"}]


def test_request_shape(llm, monkeypatch):
    fake = FakeMessages(NS(stop_reason="end_turn", content=[NS(type="text", text='{"queries": ["a"]}')]))
    monkeypatch.setattr(llm, "_claude", NS(messages=fake))
    assert llm.chat(MSGS, fmt=SCHEMA) == '{"queries": ["a"]}'
    kw = fake.calls[0]
    assert kw["model"] == "claude-haiku-5-5"
    assert kw["system"] == "Be brief."
    assert kw["messages"] == [{"role": "user", "content": "Hi"}]   # system is not a message
    assert "temperature" not in kw                                 # Haiku 5.5 rejects sampling params
    assert kw["output_config"]["effort"] == "low"
    fmt = kw["output_config"]["format"]
    assert fmt["type"] == "json_schema" and fmt["schema"]["additionalProperties"] is False
    assert "additionalProperties" not in SCHEMA                    # caller's schema untouched


def test_plain_chat_has_no_format_and_effort_not_shared(llm, monkeypatch):
    fake = FakeMessages(NS(stop_reason="end_turn", content=[NS(type="text", text="ok")]))
    monkeypatch.setattr(llm, "_claude", NS(messages=fake))
    llm.chat(MSGS, fmt=SCHEMA)
    llm.chat(MSGS)
    assert "format" not in fake.calls[1]["output_config"]


def test_refusal_returns_empty(llm, monkeypatch):
    fake = FakeMessages(NS(stop_reason="refusal", content=[]))
    monkeypatch.setattr(llm, "_claude", NS(messages=fake))
    assert llm.chat(MSGS) == ""


def test_stream(llm, monkeypatch):
    fake = FakeMessages(chunks=["Can", "berra"])
    monkeypatch.setattr(llm, "_claude", NS(messages=fake))
    assert "".join(llm.chat_stream(MSGS)) == "Canberra"
    assert "format" not in fake.calls[0]["output_config"]
