"""Embedding providers behind one small interface.

Swapping models is a config change, not a code change. The schema stores the dimension, and
startup fails loudly if the configured embedder doesn't match what's already indexed.
"""

import asyncio
import hashlib
import re
from typing import Protocol

import numpy as np

from app.config import Settings


class Embedder(Protocol):
    dim: int

    async def embed_documents(self, texts: list[str]) -> list[np.ndarray]: ...

    async def embed_query(self, text: str) -> np.ndarray: ...


class FastEmbedEmbedder:
    """Local ONNX embeddings (default BAAI/bge-small-en-v1.5). CPU-friendly, no API cost."""

    def __init__(self, model_name: str, dim: int, batch_size: int = 64):
        from fastembed import TextEmbedding  # optional dependency: pip install .[local]

        self._model = TextEmbedding(model_name)
        self.dim = dim
        self._batch_size = batch_size

    async def embed_documents(self, texts: list[str]) -> list[np.ndarray]:
        if not texts:
            return []

        # ONNX inference is CPU-bound; keep it off the event loop.
        def run():
            return list(self._model.passage_embed(texts, batch_size=self._batch_size))

        return [np.asarray(v, dtype=np.float32) for v in await asyncio.to_thread(run)]

    async def embed_query(self, text: str) -> np.ndarray:
        # bge models expect an instruction prefix for queries; query_embed adds it.
        vecs = await asyncio.to_thread(lambda: list(self._model.query_embed([text])))
        return np.asarray(vecs[0], dtype=np.float32)


_WORD_RE = re.compile(r"[a-z0-9]+")


class HashEmbedder:
    """Deterministic feature-hashing embedder (unigrams + bigrams, signed, L2-normalized).

    It has no semantic understanding, but it is fast, needs no model download, and gives
    stable vectors, which makes it right for unit tests and CI.
    """

    def __init__(self, dim: int = 384):
        self.dim = dim

    def _embed(self, text: str) -> np.ndarray:
        v = np.zeros(self.dim, dtype=np.float32)
        words = _WORD_RE.findall(text.lower())
        feats = words + [f"{a}_{b}" for a, b in zip(words, words[1:], strict=False)]
        for f in feats:
            h = int.from_bytes(hashlib.blake2b(f.encode(), digest_size=8).digest(), "little")
            v[h % self.dim] += 1.0 if (h >> 63) & 1 else -1.0
        n = np.linalg.norm(v)
        return v / n if n else v

    async def embed_documents(self, texts: list[str]) -> list[np.ndarray]:
        return [self._embed(t) for t in texts]

    async def embed_query(self, text: str) -> np.ndarray:
        return self._embed(text)


def build_embedder(settings: Settings) -> Embedder:
    if settings.embedder == "hash":
        return HashEmbedder(settings.embedding_dim)
    return FastEmbedEmbedder(settings.embedding_model, settings.embedding_dim)
