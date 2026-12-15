-- Crawl runs: one row per (spider, day). The UNIQUE constraint is the
-- idempotency guarantee — enqueueing the same spider twice on the same day
-- is a no-op, even under concurrent requests.
CREATE TABLE runs (
    id              BIGSERIAL PRIMARY KEY,
    spider          TEXT        NOT NULL,
    run_date        DATE        NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    attempt         INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 3,
    items_scraped   INT         NOT NULL DEFAULT 0,
    error           TEXT,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    enqueued_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    UNIQUE (spider, run_date)
);

-- Partial index: the worker's claim query only ever scans queued rows.
CREATE INDEX idx_runs_claimable ON runs (next_attempt_at) WHERE status = 'queued';

-- Scraped items. fingerprint is a sha256 of the canonical item JSON;
-- UNIQUE (run_id, fingerprint) deduplicates within a run so a spider that
-- sees the same record twice stores it once.
CREATE TABLE items (
    id          BIGSERIAL PRIMARY KEY,
    run_id      BIGINT      NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    spider      TEXT        NOT NULL,
    run_date    DATE        NOT NULL,
    fingerprint TEXT        NOT NULL,
    data        JSONB       NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, fingerprint)
);

CREATE INDEX idx_items_spider_date ON items (spider, run_date, id);
