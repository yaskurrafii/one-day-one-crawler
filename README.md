# one-day-one-crawler

A tiny crawler platform with a daily habit built in: **add one Scrapy spider
a day** — the platform schedules it, runs it, retries it, and serves its data
over HTTP.

The API looks simple (five endpoints). The engineering is underneath:

| Looks like | Is actually |
|---|---|
| "run this spider today" | idempotent enqueue via `UNIQUE (spider, run_date)` — races included |
| "a worker picks up jobs" | `FOR UPDATE SKIP LOCKED` claims: N workers, zero double-claims |
| "it failed, run it again" | automatic re-queue with backoff, capped by `max_attempts` |
| "a spider hung" | subprocess isolation + kill-able timeout; the platform never dies with a spider |
| "show me the data" | JSONB items, per-run sha256 dedup, keyset pagination |

```
┌──────────┐   POST /spiders/{name}/runs   ┌──────────────────────────┐
│  FastAPI │ ────────────────────────────▶ │  Postgres                │
│   (api)  │ ◀──────────────────────────── │  runs ─ queue + history  │
└──────────┘   GET /runs /items ...        │  items ─ scraped data    │
                                           └────────────▲─────────────┘
┌──────────┐  claim (SKIP LOCKED)                       │ items
│  worker  │ ───────────────────────────▶ ┌─────────────┴────────────┐
│          │  + daily scheduler           │  scrapy crawl <spider>   │
└──────────┘                              │  (subprocess, RUN_ID=…)  │
                                          └──────────────────────────┘
```

## Quickstart

```bash
cp .env.example .env   # local API key; compose refuses to start without one
docker compose up --build
```

That's Postgres + API (`:8000`) + worker. The worker immediately schedules
today's run for every spider. Then:

```bash
# what spiders exist, and how their last run went
curl localhost:8000/spiders

# trigger a run by hand (idempotent — do it twice, get the same run back)
curl -X POST localhost:8000/spiders/quotes/runs -H "X-API-Key: dev-api-key"

# watch it
curl localhost:8000/runs?spider=quotes

# the data
curl "localhost:8000/items?spider=quotes&limit=5"
curl localhost:8000/spiders/quotes/items/latest
```

Interactive docs: http://localhost:8000/docs

## The daily ritual: adding a spider

Drop one file into `crawlers/spiders/` — that's the whole integration:

```python
import scrapy

class HackerSpider(scrapy.Spider):
    name = "day3_something"
    start_urls = ["https://example.org/"]

    def parse(self, response):
        yield {"title": response.css("h1::text").get()}
```

Restart the worker. The spider now appears in `GET /spiders`, gets scheduled
daily, and its items are served by the API. No registration, no config —
the filesystem is the registry (`app/registry.py`).

Every spider inherits polite defaults from `crawlers/settings.py`:
robots.txt compliance, autothrottle, low per-domain concurrency. Develop a
new spider standalone with `scrapy crawl <name>` (without a `RUN_ID` the
Postgres pipeline disables itself).

## Local development

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt
make db-up       # Postgres only, on :5433
make api         # uvicorn with reload
make worker      # the claim/schedule loop
```

## Tests

```bash
make test        # 23 tests: queue races, idempotency, retries, timeouts, API
make test-e2e    # + one real crawl of quotes.toscrape.com through the worker
make lint
```

The interesting ones (`tests/test_domain.py`) hammer the queue with
concurrent enqueues and claims and assert that exactly one of each wins.
CI runs everything (minus the network test) on every push.

## Configuration

| Env var | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql://crawler:crawler@localhost:5433/crawler` | Postgres DSN |
| `API_KEY` | *(none — compose reads it from `.env`)* | mutating endpoints require `X-API-Key`; **fail closed**: unset means writes are disabled (503) |
| `SCHEDULE_UTC_HOUR` | `0` | hour (UTC) after which today's runs are enqueued |
| `RUN_TIMEOUT_SECONDS` | `600` | per-crawl subprocess timeout |
| `POLL_SECONDS` | `3` | worker idle poll interval |

Read endpoints (`GET /runs`, `/items`, …) are deliberately public — this is
a demo/portfolio platform serving sandbox data. Scope any real deployment
accordingly.

## Design

Why Postgres-as-queue instead of Celery or Scrapyd, why subprocesses, why
JSONB — the trade-offs live in [docs/DESIGN.md](docs/DESIGN.md).

Roadmap: day-over-day diffing of scraped data, exponential backoff,
per-spider schedules, multi-worker deployment (the claim query is already
safe for it).

## License

MIT
