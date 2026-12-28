# Deploying the public demo

The demo runs for free on **Render** (app and Redis) and **Neon** (Postgres with pgvector). You pay only for Claude API usage, which the app caps per day.

```
Browser ──► Render web service (Docker: FastAPI + local embedding model)
                 ├──► Render Key Value (Redis: cache, rate limits, daily budget)
                 ├──► Neon Postgres (documents, chunks, pgvector + full-text indexes)
                 └──► Claude API (answers)
```

Free tiers change. Check each provider's current limits when you sign up.

## 1. Postgres on Neon (about 3 minutes)

1. Sign up at neon.tech and create a project (any region; pick the one closest to Render's region, e.g. US East / Ohio).
2. On the project dashboard, open **Connect**. **Turn off "Connection pooling"** so you get the *direct* connection string (its host does not contain `-pooler`).
3. Copy the string. It looks like `postgresql://user:pass@ep-xxx.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require`. You can paste it as-is: the app strips `channel_binding`, which its Postgres driver doesn't support.

You don't need to create any tables. The app enables pgvector and creates its schema on first start.

## 2. A Claude API key with a spending limit

1. In the Claude Console (platform.claude.com), create an API key for this project.
2. **Set a monthly spend limit** for the workspace in the Console's limits settings. The app's daily cap (`DOCSOPS_DAILY_QUERY_LIMIT=200`) is the first guard, and the Console limit is the backstop.

## 3. Deploy on Render

1. Push this repo to GitHub.
2. In Render: **New → Blueprint**, connect your GitHub account, and select the repo. Render reads `render.yaml` and proposes a web service (`docsops-rag`) and a Key Value instance (`docsops-cache`).
3. When asked, paste:
   - `ANTHROPIC_API_KEY`: your key from step 2
   - `DOCSOPS_DATABASE_URL`: the Neon string from step 1
4. Click **Apply**. The first build takes several minutes because the Docker image downloads and bakes in the embedding model.
5. When the service shows **Live**, open its `https://docsops-rag-xxxx.onrender.com` URL. The sample docs are indexed automatically on startup, so you can ask questions right away.

**If the Blueprint is rejected** (Render occasionally renames fields), create the two pieces by hand instead:
- **New → Key Value**, free plan. Copy its *internal* connection URL.
- **New → Web Service** from the repo, runtime **Docker**, free plan, health check path `/healthz`. Add the environment variables listed in `render.yaml`, with `DOCSOPS_REDIS_URL` set to the Key Value URL and `DOCSOPS_ADMIN_TOKEN` set to a long random string.

## 4. Check it

```bash
curl https://YOUR-APP.onrender.com/healthz          # {"status":"ok"}
curl https://YOUR-APP.onrender.com/v1/info          # read_only: true, daily limit, model
```

Uploading a document needs the admin token (find `DOCSOPS_ADMIN_TOKEN` in the service's **Environment** tab):

```bash
curl -X POST https://YOUR-APP.onrender.com/v1/tenants/demo/documents/text \
  -H "X-Admin-Token: $TOKEN" -H 'content-type: application/json' \
  -d '{"source_uri": "notes/redis.md", "content": "# Redis\n\n## Failover\n..."}'
```

You can also paste the token into the "Add a document" panel of the web UI.

## What protects the public demo

| Risk | Protection | Setting |
|---|---|---|
| Strangers uploading content | Uploads and deletes require `X-Admin-Token` | `DOCSOPS_ADMIN_TOKEN` |
| Runaway Claude bill | Global cap on Claude calls per UTC day. Cached answers stay free and keep working. | `DOCSOPS_DAILY_QUERY_LIMIT=200` |
| One visitor using up the cap | Per-IP limit, using the address Render's proxy appends (can't be spoofed by the client) | `DOCSOPS_RATE_LIMIT_PER_IP_PER_MINUTE=6`, `DOCSOPS_TRUSTED_PROXY_HOPS=1` |
| Long, expensive answers | Output token cap | `DOCSOPS_LLM_MAX_TOKENS=1500` |
| Anything else | Monthly spend limit on the API key | Claude Console |

## Free-tier behaviour to know before a live demo

- **Cold starts.** A free Render service sleeps after about 15 minutes without traffic, and the first request then takes around a minute (container start plus model load). **Open the URL a minute or two before you present.**
- **Memory.** The free instance has 512 MB. The app runs one uvicorn worker with the reranker off to fit. On a paid instance, set `DOCSOPS_RERANKER=cross-encoder` and `WEB_CONCURRENCY=2`.
- **Key Value is in-memory.** A restart clears the cache and rate-limit counters. That's harmless: they rebuild on their own.
- **No background worker** on the free plan, so ingestion runs inline (`DOCSOPS_INGEST_MODE=inline`). The queue-based worker is shown in `docker-compose.yml`. Mention in interviews that production uses the queue and the demo uses inline mode to stay on the free tier.

## Alternative: one small VM (EC2, Lightsail, etc.)

If you prefer a server you control, the existing `docker-compose.yml` runs the full stack, including the queue workers, Postgres and Prometheus:

```bash
git clone https://github.com/YOU/docsops-rag && cd docsops-rag
cp .env.example .env    # add ANTHROPIC_API_KEY, DOCSOPS_ADMIN_TOKEN, DOCSOPS_DAILY_QUERY_LIMIT, DOCSOPS_SEED_TENANT=demo
docker compose up --build -d
```

Put Caddy or nginx in front for HTTPS, and set `DOCSOPS_TRUSTED_PROXY_HOPS=1`. This costs a few dollars a month but has no cold starts.
