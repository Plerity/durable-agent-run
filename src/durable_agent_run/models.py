"""Model back ends: a replay of recorded outputs, a local Ollama server, and the Anthropic API.

All three expose `stream(messages)`, an iterator of `Chunk`. Only the standard
library is used. Nothing here is imported by the journal; the executors take any
object with a `stream` method.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
import time
from typing import Any, Dict, Iterator, List, Optional
import urllib.request

from .probe import Probe
from .world import canonical, letters, sha

N_CHUNKS = 6  # how many pieces a replayed response is streamed in


@dataclass(frozen=True)
class Chunk:
    text: str
    input_tokens: int = 0  # token counts are deltas: summed over a stream they give the call's usage
    output_tokens: int = 0


@dataclass(frozen=True)
class ModelReply:
    text: str
    input_tokens: int
    output_tokens: int


def messages_hash(messages: List[Dict[str, str]]) -> str:
    """The key of a recorded reply. The prefix keeps a secret scanner from taking the digest for a credential."""
    return "h:" + letters(sha(canonical(messages)))


def estimate_tokens(text: str) -> int:
    """A rough count (characters / 4) used only for scripted tapes, which no tokenizer ever saw."""
    return max(1, (len(text) + 3) // 4)


def split_chunks(text: str, n: int = N_CHUNKS) -> List[str]:
    n = max(1, min(n, len(text)))
    size, extra = divmod(len(text), n)
    out, at = [], 0
    for i in range(n):
        end = at + size + (1 if i < extra else 0)
        out.append(text[at:end])
        at = end
    return out


class TapeMiss(KeyError):
    """The replay tape has no recording for this exact conversation."""


class ReplayModel:
    """Streams recorded outputs. Entries are looked up by the hash of the whole conversation."""

    name = "replay"

    def __init__(self, tape: List[Dict[str, Any]], chunk_s: float = 0.0) -> None:
        self.by_hash = {e["hash"]: e for e in tape}
        self.chunk_s = chunk_s

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        entry = self.by_hash.get(messages_hash(messages))
        if entry is None:
            raise TapeMiss("no recording for this conversation")
        pieces = split_chunks(entry["text"])
        for i, piece in enumerate(pieces):
            time.sleep(self.chunk_s)
            out = entry["output_tokens"] * (i + 1) // len(pieces) - entry["output_tokens"] * i // len(pieces)
            yield Chunk(piece, entry["input_tokens"] if i == 0 else 0, out)


def _post(url: str, body: Dict[str, Any], headers: Dict[str, str], timeout: float, use_proxy: bool) -> Any:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"content-type": "application/json", **headers})
    opener = urllib.request.build_opener() if use_proxy else urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return opener.open(req, timeout=timeout)


class OllamaModel:
    """A local Ollama server (`/api/chat`, streamed). No credential is sent."""

    def __init__(self, model: str, base_url: str = "http://localhost:11434", timeout_s: float = 300.0) -> None:
        self.name = model
        self.url = base_url.rstrip("/") + "/api/chat"
        self.timeout_s = timeout_s

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        body: Dict[str, Any] = {
            "model": self.name,
            "messages": messages,
            "stream": True,
            "options": {"temperature": 0, "num_predict": 600, "seed": 7},
        }
        if "gpt-oss" in self.name:
            body["think"] = "low"  # this family takes a reasoning level, not a switch, and mis-handles format=json
        else:
            body["think"] = False
            body["format"] = "json"
        with _post(self.url, body, {}, self.timeout_s, use_proxy=False) as resp:
            for line in resp:
                if not line.strip():
                    continue
                obj = json.loads(line)
                done = bool(obj.get("done"))
                message = obj.get("message", {})
                text = message.get("content", "")
                calls = message.get("tool_calls") or []
                if calls:  # some models answer with a native tool call; rewrite the first one in our JSON form
                    fn = calls[0]["function"]
                    text = json.dumps({"tool": fn["name"], "args": fn.get("arguments", {})})
                # Ollama reports prompt and output token counts on the final line only.
                yield Chunk(text, int(obj.get("prompt_eval_count", 0)) if done else 0, int(obj.get("eval_count", 0)) if done else 0)


class AnthropicModel:
    """The Anthropic Messages API, streamed. The key is read from ANTHROPIC_API_KEY and sent only to `base_url`."""

    def __init__(self, model: str, base_url: str = "https://api.anthropic.com", timeout_s: float = 120.0, max_tokens: int = 400) -> None:
        self.name = model
        self.url = base_url.rstrip("/") + "/v1/messages"
        self.timeout_s = timeout_s
        self.max_tokens = max_tokens

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        key = os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            raise RuntimeError("ANTHROPIC_API_KEY is not set")
        system = "\n\n".join(m["content"] for m in messages if m["role"] == "system")
        body = {
            "model": self.name,
            "max_tokens": self.max_tokens,
            "system": system,
            "messages": [m for m in messages if m["role"] != "system"],
            "stream": True,
        }
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        with _post(self.url, body, headers, self.timeout_s, use_proxy=True) as resp:
            for raw in resp:
                line = raw.decode().strip()
                if not line.startswith("data:"):
                    continue
                obj = json.loads(line[5:])
                kind = obj.get("type")
                if kind == "message_start":
                    yield Chunk("", int(obj["message"]["usage"].get("input_tokens", 0)))
                elif kind == "content_block_delta" and obj["delta"].get("type") == "text_delta":
                    yield Chunk(obj["delta"]["text"])
                elif kind == "message_delta":
                    yield Chunk("", 0, int(obj.get("usage", {}).get("output_tokens", 0)))


class RecordingModel:
    """Wraps a live model and appends each complete response to a tape that `ReplayModel` can play."""

    def __init__(self, inner: Any, path: str) -> None:
        self.inner, self.path, self.name = inner, path, inner.name

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        text, tin, tout = [], 0, 0
        for ch in self.inner.stream(messages):
            text.append(ch.text)
            tin += ch.input_tokens
            tout += ch.output_tokens
            yield ch
        entry = {"hash": messages_hash(messages), "text": "".join(text), "input_tokens": tin, "output_tokens": tout}
        with open(self.path, "a") as fh:
            fh.write(json.dumps(entry) + "\n")


def stream_reply(model: Any, messages: List[Dict[str, str]], probe: Probe, op: int, on_chunk: Optional[Any] = None) -> ModelReply:
    """Drain one model call, reporting tokens and announcing a kill site after every chunk."""
    text, tin, tout, k = [], 0, 0, 0
    for ch in model.stream(messages):
        k += 1
        text.append(ch.text)
        tin += ch.input_tokens
        tout += ch.output_tokens
        probe.emit("tokens", op=op, i=ch.input_tokens, o=ch.output_tokens)
        if on_chunk is not None:
            on_chunk()
        probe.hit("model.chunk", chunk=k)
    return ModelReply("".join(text), tin, tout)
