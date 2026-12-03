"""LLM + embeddings behind one interface: Ollama (local GPU) or Gemini on Vertex AI (cloud).

LLM_PROVIDER picks the backend; every service imports this module, not a backend directly.
Messages use the OpenAI-style shape [{"role": "system"|"user"|"assistant", "content": str}].
"""
from collections.abc import Iterator

from . import config

if config.LLM_PROVIDER == "vertex":
    from google import genai
    from google.genai import types

    # Gemini runs on the location VERTEX_LLM_LOCATION (global: Google picks where), embeddings in
    # europe-west4. Auth: Application Default Credentials (Workload Identity in the cluster).
    _chat = genai.Client(vertexai=True, project=config.VERTEX_PROJECT, location=config.VERTEX_LLM_LOCATION)
    _emb = genai.Client(vertexai=True, project=config.VERTEX_PROJECT, location=config.VERTEX_EMBED_LOCATION)
    EMBED_BATCH = 100  # well under the per-request limits (250 inputs, 20k tokens)
    _TASK = {"document": "RETRIEVAL_DOCUMENT", "query": "RETRIEVAL_QUERY"}

    def _split(messages: list[dict]) -> tuple[str | None, list]:
        system = "\n\n".join(m["content"] for m in messages if m["role"] == "system") or None
        contents = [types.Content(role="model" if m["role"] == "assistant" else "user",
                                  parts=[types.Part(text=m["content"])])
                    for m in messages if m["role"] != "system"]
        return system, contents

    def _config(system: str | None, temperature: float, fmt: dict | None = None) -> "types.GenerateContentConfig":
        cfg = {"system_instruction": system, "temperature": temperature}
        if fmt is not None:
            cfg.update(response_mime_type="application/json", response_json_schema=fmt)
        return types.GenerateContentConfig(**cfg)

    def chat(messages: list[dict], fmt: dict | None = None, temperature: float = 0.2) -> str:
        system, contents = _split(messages)
        r = _chat.models.generate_content(model=config.LLM_MODEL, contents=contents,
                                          config=_config(system, temperature, fmt))
        return r.text or ""

    def chat_stream(messages: list[dict], temperature: float = 0.2) -> Iterator[str]:
        system, contents = _split(messages)
        for chunk in _chat.models.generate_content_stream(model=config.LLM_MODEL, contents=contents,
                                                          config=_config(system, temperature)):
            if chunk.text:
                yield chunk.text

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

    def chat(messages: list[dict], fmt: dict | None = None, temperature: float = 0.2) -> str:
        return ollama.chat(messages, fmt=fmt, temperature=temperature)

    def chat_stream(messages: list[dict], temperature: float = 0.2) -> Iterator[str]:
        return ollama.chat_stream(messages, temperature=temperature)

    def embed(texts: list[str], task: str = "document") -> list[list[float]]:
        return ollama.embed(texts)  # qwen3-embedding has no task types
