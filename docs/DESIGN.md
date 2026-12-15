# Design: one-day-one-crawler

## Intent

A crawler platform with a daily habit built in: add one Scrapy spider per
day, and the platform schedules it, runs it, retries it, and serves its data
over HTTP. The API surface is deliberately small; the engineering lives in
the guarantees underneath it.

## Goals

- Adding a spider = adding one file. No registration, no config, no DB row.
- Exactly one run per (spider, day), no matter how many times it is
  triggered or how many schedulers race.
- A crashing, hanging or buggy spider can never take the platform down.
- Failures retry automatically, with backoff, up to a cap.
- Scraped data is queryable (filtering + keyset pagination) the moment a
  run finishes.
- Polite by default: robots.txt, autothrottle, low per-domain concurrency.

## Non-goals (v1)

- Distributed workers beyond one machine (the claim query already supports
  N workers; deploying them is just not v1's problem).
- Day-over-day diffing of scraped data, webhooks, metrics dashboards.
- Auth beyond a single optional API key on mutating endpoints.

## Anti-goals

- Scraping sites that forbid it. The default settings obey robots.txt and
  the bundled spiders target toscrape.com sandboxes on purpose.
- A config system. The filesystem is the spider registry; env vars are the
  config.

## Approaches considered

1. **Scrapyd / existing orchestrators** — solves running spiders, but hides
   exactly the scheduling/queue/retry engineering this project exists to
   demonstrate, and brings its own daemon to operate.
2. **Celery + broker** — real queue, but adds Redis/RabbitMQ to operate and
   buries the interesting semantics inside a framework.
3. **Postgres as the queue (chosen)** — `UNIQUE (spider, run_date)` gives
   idempotency, `FOR UPDATE SKIP LOCKED` gives race-safe claiming, and the
   queue lives in the same transactional store as the data. One database,
   zero extra moving parts, and the semantics are visible in ~200 lines of
   `app/domain.py`.

## Decisions

- **FastAPI + psycopg3 (async) + plain SQL.** No ORM: the queue semantics
  *are* SQL; hiding them would defeat the point.
- **Scrapy runs as a subprocess** (`scrapy crawl <name> -s RUN_ID=<id>`):
  crash isolation, a kill-able timeout, and Scrapy's twisted reactor stays
  out of the API's asyncio loop.
- **Worker owns the scheduler.** Every tick it idempotently enqueues today's
  runs; the UNIQUE constraint makes double-scheduling impossible, so the
  scheduler needs no state and N workers can run it concurrently.
- **Items are JSONB + a sha256 fingerprint**, deduplicated per run. Spiders
  stay schema-free; the platform stays generic.
- **Retry: re-queue with fixed 60s backoff, max 3 attempts** (ponytail:
  exponential backoff is a one-line change if crawls start flapping).

## Left to the builder (roadmap)

- Day-over-day diffing (`items` already carries `run_date` + fingerprints).
- Exponential backoff, per-spider schedules, run cancellation.
- Multiple worker processes/machines (claim query already safe).
