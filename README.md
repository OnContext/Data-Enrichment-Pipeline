# Data Enrichment Pipeline

A small FastAPI service. You give it a URL, it runs the URL through a
three-step workflow (scrape, parse, score) asynchronously, and streams each
step back to the browser as Server-Sent Events.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --reload
```

Open <http://localhost:8000>.

## API

| Method | Path                       | Purpose |
| ------ | -------------------------- | --- |
| `GET`  | `/`                        | Minimal inline HTML client |
| `POST` | `/enrich`                  | `{ "url": ... }` returns `{ "job_id" }` with status 202, non-blocking |
| `GET`  | `/enrich/{job_id}/stream`  | SSE feed: `scrape` / `parse` / `score` / `done` events |
| `GET`  | `/enrich/{job_id}`         | JSON snapshot of `JobStatus` with full event history |

## Scoring rubric

Lighthouse-style: **12 equal-weighted pass/fail audits**, final score =
`passes / total × 100`. No proprietary weights and no magic numbers. The
rubric is listed verbatim in each `ParseResult.audits` entry so the score is
fully auditable from the output alone.

| # | Audit | Check |
|---|---|---|
| 1 | `status-2xx` | HTTP 200–299 |
| 2 | `indexable` | No `<meta name="robots" content="noindex">` |
| 3 | `title` | `<title>` present, 10–70 chars |
| 4 | `meta-description` | 50–160 chars |
| 5 | `canonical` | `<link rel="canonical">` with absolute URL |
| 6 | `viewport` | `<meta name="viewport">` present |
| 7 | `h1` | At least one `<h1>` |
| 8 | `open-graph` | Any `<meta property="og:*">` |
| 9 | `lang` | `<html lang="...">` present |
| 10 | `descriptive-links` | ≥80% anchors with non-generic text |
| 11 | `content-length` | ≥100 words |
| 12 | `image-alt` | ≥80% images have `alt` text |

Audits 1–10 mirror the [Lighthouse SEO category][lhse] (equal-weighted
pass/fail, `passes / total`). Audits 11–12 are widely-used on-page signals
from general SEO site audits. There are no heuristic weights, so every check
contributes the same, and the final score maps directly to "how many
standard on-page SEO checks did this page satisfy."

[lhse]: https://github.com/GoogleChrome/lighthouse/blob/main/docs/scoring.md

## Tech choices

- **FastAPI 0.136 native SSE** (`fastapi.sse.EventSourceResponse`). It handles
  keep-alive pings, correct headers, and (importantly) honors the browser's
  `Last-Event-ID` header on reconnect, so replay does not duplicate events.
- **Pub/sub is an append-log plus `asyncio.Condition`.** `JobFeed` is a list
  guarded by a condition variable. Publishers append and `notify_all`;
  subscribers snapshot from a `from_seq` offset and `wait()` for more. That
  gives us N subscribers for free, no queue backpressure, no subscribe or
  unsubscribe bookkeeping, and client disconnects never block the producer.
- **Reconnect replay via `Last-Event-ID`.** Each `ServerSentEvent` carries a
  monotonic `id`. The browser auto-reconnects with the last `id` it saw, and
  the stream resumes at `id + 1`.
- **Pydantic v2 discriminated union** on `Event`, which gives fast and
  unambiguous validation along with a self-documenting wire format.
- **Tracked `asyncio.Task` set (not `TaskGroup`).** Strong references prevent
  GC mid-flight, and `JobManager.shutdown` cancels in-flight tasks so Ctrl-C
  does not hang.
- **Shared `httpx.AsyncClient` via lifespan**, so one connection pool serves
  every job.

## Requirements traceability

| Spec clause | Where it lives |
| --- | --- |
| `POST /enrich` returns immediately | `main.py:enrich`, which spawns a task and returns 202 |
| Results stream incrementally | `pipeline.run_pipeline` publishes per step |
| Terminal `done` always emitted | `finally` in `run_pipeline`, on success or failure |
| Step errors surface as structured events, do not crash the pipeline | Each step has its own try/except and publishes a `StepEvent(status="error", message=...)` on failure. Downstream steps still run and emit their own events, so the consumer always sees three step events followed by `done` |
| Client disconnects don't stop the pipeline | Pipeline runs on its own task; `publish` never awaits a subscriber |
| Results retrievable after disconnect | `GET /enrich/{id}` returns full `JobStatus`; stream replays via `Last-Event-ID` |
| Typed models everywhere | All step I/O, events, and status are Pydantic v2 models |

## Trade-offs

- **In-memory state.** Jobs do not survive a restart. The production path is
  to swap `JobManager` + `JobFeed` for Redis Streams (same `from_seq` tail
  semantics).
- **Single process.** For real load, put a broker between `POST /enrich` and
  worker processes.
- **No SSRF guard or rate limiting.** The scraper fetches whatever the caller
  asks for.

## Layout

```
main.py          # FastAPI app, routes, lifespan, inline HTML
models.py        # Pydantic models
pipeline.py      # scrape / parse / score + runner
jobs.py          # JobFeed, Job, JobManager
requirements.txt
```
