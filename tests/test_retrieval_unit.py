import numpy as np

from app.retrieval.embeddings import HashEmbedder
from app.retrieval.search import RetrievedChunk, reciprocal_rank_fusion, to_or_tsquery


def _c(i: int) -> RetrievedChunk:
    return RetrievedChunk(i, "d", "t", "s", "", f"chunk {i}", 0.0)


def test_rrf_rewards_agreement_between_retrievers():
    dense = [_c(1), _c(2), _c(3)]
    sparse = [_c(3), _c(4), _c(1)]
    fused = reciprocal_rank_fusion({"vector": dense, "keyword": sparse}, k=60)
    ids = [c.chunk_id for c in fused]
    # 1 and 3 appear in both lists, so they beat chunks seen by only one retriever
    assert set(ids[:2]) == {1, 3}
    assert fused[0].ranks.keys() == {"vector", "keyword"}
    assert len(ids) == 4  # deduplicated


def test_rrf_does_not_mutate_inputs():
    dense = [_c(1)]
    reciprocal_rank_fusion({"vector": dense, "keyword": [_c(1)]})
    assert dense[0].score == 0.0 and dense[0].ranks == {}


def test_or_tsquery_is_sanitized():
    q = to_or_tsquery("What's DB_POOL_MAX? ); DROP TABLE chunks; -- & | !")
    terms = set(q.split(" | "))
    assert terms == {"what", "db_pool_max", "drop", "table", "chunks"}
    assert all(ch.isalnum() or ch in "_ |" for ch in q)
    assert to_or_tsquery("?!") == ""


async def test_hash_embedder_is_normalized_and_lexically_meaningful():
    e = HashEmbedder(384)
    a, b, c = await e.embed_documents(
        ["restart the payments api", "restart payments api pods", "quarterly tax filing"]
    )
    assert abs(np.linalg.norm(a) - 1) < 1e-5
    assert a @ b > a @ c
