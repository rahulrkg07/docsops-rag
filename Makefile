.PHONY: install up down test lint eval eval-full seed run worker

install:            ## local dev environment
	python -m venv .venv && .venv/bin/pip install -e ".[local,dev]"

up:                 ## full stack in Docker
	docker compose up --build -d

down:
	docker compose down

run:                ## API on the host (needs Postgres + Redis, e.g. `docker compose up -d postgres redis`)
	uvicorn app.main:app --reload

worker:
	python -m app.ingestion.worker

seed:               ## index the sample docs into tenant "demo"
	for f in sample_docs/*.md; do curl -s -F "file=@$$f" localhost:8000/v1/tenants/demo/documents; echo; done

test:
	pytest -q

lint:
	ruff check . && ruff format --check .

eval:               ## retrieval benchmark: vector vs BM25 vs hybrid (+ reranker)
	python -m eval.run_eval --rerank

eval-full:          ## end-to-end answer quality with Claude + LLM-as-judge (costs API tokens)
	python -m eval.run_eval --rerank --generate --judge
