FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    FASTEMBED_CACHE_PATH=/models
WORKDIR /srv

COPY pyproject.toml ./
COPY app ./app
RUN pip install --no-cache-dir ".[local]"

# Bake the embedding + reranker models into the image so pods start without network access.
RUN python -c "from fastembed import TextEmbedding; TextEmbedding('BAAI/bge-small-en-v1.5')" && \
    python -c "from fastembed.rerank.cross_encoder import TextCrossEncoder; TextCrossEncoder('Xenova/ms-marco-MiniLM-L-6-v2')"

COPY eval ./eval
COPY sample_docs ./sample_docs

RUN useradd --create-home --uid 10001 app && chown -R app /srv /models
USER app

# Hosts like Render, Fly and Railway inject PORT; WEB_CONCURRENCY sets uvicorn workers. Each
# worker loads its own copy of the embedding model, so keep 1 on small (512 MB) instances.
ENV PORT=8000 WEB_CONCURRENCY=1
EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port $PORT --workers $WEB_CONCURRENCY"]
