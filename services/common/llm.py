"""LLM + embeddings behind one interface, so services never import a backend directly.

LLM_PROVIDER   (chat):       ollama (local GPU, default) | anthropic (Claude API) | vertex (Gemini)
EMBED_PROVIDER (embeddings): ollama | vertex. Defaults to ollama with LLM_PROVIDER=ollama, else vertex.
Each embedding backend has its own model and size: give each its own QDRANT_COLLECTION and EMBED_DIM.
Messages use the shape [{"role": "system"|"user"|"assistant", "content": str}].

Cloud setup (2026-12): Claude for chat (prepaid credit = hard spending cap), Vertex embeddings
(paid from the Google Cloud trial). Gemini chat is supported but refuses free-trial accounts.
"""
import copy
from collections.abc import Iterator

from . import config

# ---- chat -------------------------------------------------------------------------------------

if config.LLM_PROVIDER == "anthropic":
    _claude = None  # created on first use: the Spark image shares this module but only embeds

    def _client():
        global _claude
        if _claude is None:
            import anthropic
            _claude = anthropic.Anthropic(timeout=60.0)  # key from ANTHROPIC_API_KEY (Secret wqa-anthropic)
        return _claude

    # Haiku is fast and cheap; these tasks (search queries, short cited answers) need little thinking.
    _CLAUDE_ARGS = {"max_tokens": config.LLM_MAX_TOKENS, "output_config": {"effort": config.LLM_EFFORT}}

    def _claude_split(messages: list[dict]) -> tuple[str | None, list[dict]]:
        system = "\n\n".join(m["content"] for m in messages if m["role"] == "system") or None
        return system, [m for m in messages if m["role"] != "system"]

    def _strict(schema: dict) -> dict:
        """JSON-schema output needs additionalProperties: false on every object."""
        schema = copy.deepcopy(schema)
        stack = [schema]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                if node.get("type") == "object":
                    node.setdefault("additionalProperties", False)
                stack.extend(node.values())
            elif isinstance(node, list):
                stack.extend(node)
        return schema

    def _kwargs(messages: list[dict], fmt: dict | None = None) -> dict:
        system, msgs = _claude_split(messages)
        kw = {"model": config.LLM_MODEL, "messages": msgs, **copy.deepcopy(_CLAUDE_ARGS)}
        if system:
            kw["system"] = system
        if fmt is not None:
            kw["output_config"]["format"] = {"type": "json_schema", "schema": _strict(fmt)}
        return kw

    # temperature is accepted for interface compatibility only: Haiku 5.5 rejects non-default sampling.
    def chat(messages: list[dict], fmt: dict | None = None, temperature: float = 0.2) -> str:
        r = _client().messages.create(**_kwargs(messages, fmt))
        if r.stop_reason == "refusal":
            return ""
        return "".join(b.text for b in r.content if b.type == "text")

    def chat_stream(messages: list[dict], temperature: float = 0.2) -> Iterator[str]:
        with _client().messages.stream(**_kwargs(messages)) as stream:
            yield from stream.text_stream

elif config.LLM_PROVIDER == "vertex":
    from google import genai
    from google.genai import types

    # Gemini on VERTEX_LLM_LOCATION (global: Google picks where). Auth: Application Default Credentials.
    _gemini = genai.Client(vertexai=True, project=config.VERTEX_PROJECT, location=config.VERTEX_LLM_LOCATION)

    def _gemini_split(messages: list[dict]) -> tuple[str | None, list]:
        system = "\n\n".join(m["content"] for m in messages if m["role"] == "system") or None
        contents = [types.Content(role="model" if m["role"] == "assistant" else "user",
                                  parts=[types.Part(text=m["content"])])
                    for m in messages if m["role"] != "system"]
        return system, contents

    def _gemini_config(system: str | None, temperature: float, fmt: dict | None = None):
        cfg = {"system_instruction": system, "temperature": temperature}
        if fmt is not None:
            cfg.update(response_mime_type="application/json", response_json_schema=fmt)
        return types.GenerateContentConfig(**cfg)

    def chat(messages: list[dict], fmt: dict | None = None, temperature: float = 0.2) -> str:
        system, contents = _gemini_split(messages)
        r = _gemini.models.generate_content(model=config.LLM_MODEL, contents=contents,
                                            config=_gemini_config(system, temperature, fmt))
        return r.text or ""

    def chat_stream(messages: list[dict], temperature: float = 0.2) -> Iterator[str]:
        system, contents = _gemini_split(messages)
        for chunk in _gemini.models.generate_content_stream(model=config.LLM_MODEL, contents=contents,
                                                            config=_gemini_config(system, temperature)):
            if chunk.text:
                yield chunk.text

else:
    from . import ollama

    def chat(messages: list[dict], fmt: dict | None = None, temperature: float = 0.2) -> str:
        return ollama.chat(messages, fmt=fmt, temperature=temperature)

    def chat_stream(messages: list[dict], temperature: float = 0.2) -> Iterator[str]:
        return ollama.chat_stream(messages, temperature=temperature)


# ---- embeddings -------------------------------------------------------------------------------

if config.EMBED_PROVIDER == "vertex":
    from google import genai
    from google.genai import types

    _emb = genai.Client(vertexai=True, project=config.VERTEX_PROJECT, location=config.VERTEX_EMBED_LOCATION)
    EMBED_BATCH = 100  # well under the per-request limits (250 inputs, 20k tokens)
    _TASK = {"document": "RETRIEVAL_DOCUMENT", "query": "RETRIEVAL_QUERY"}

    def embed(texts: list[str], task: str = "document") -> list[list[float]]:
        out: list[list[float]] = []
        for i in range(0, len(texts), EMBED_BATCH):
            r = _emb.models.embed_content(
                model=config.EMBED_MODEL, contents=texts[i:i + EMBED_BATCH],
                config=types.EmbedContentConfig(task_type=_TASK[task], output_dimensionality=config.EMBED_DIM))
            out.extend(e.values for e in r.embeddings)
        return out

else:
    from . import ollama

    def embed(texts: list[str], task: str = "document") -> list[list[float]]:
        return ollama.embed(texts)  # qwen3-embedding has no task types
