"""Run lifecycle: enqueue (idempotent), claim (race-safe), finish (with retry).

All queue semantics live here, on top of two Postgres guarantees:
- UNIQUE (spider, run_date) makes daily enqueueing idempotent under concurrency.
- FOR UPDATE SKIP LOCKED lets any number of workers claim runs without ever
  picking the same one twice.
"""

import datetime
from typing import Any

from psycopg_pool import AsyncConnectionPool

RETRY_DELAY_SECONDS = 60  # ponytail: fixed delay; make it exponential if crawls start flapping


class DomainError(Exception):
    status_code = 400

    def __init__(self, detail: str) -> None:
        self.detail = detail
        super().__init__(detail)


class UnknownSpider(DomainError):
    status_code = 404


class RunNotFound(DomainError):
    status_code = 404


async def enqueue_run(
    pool: AsyncConnectionPool, spider: str, run_date: datetime.date
) -> tuple[dict[str, Any], bool]:
    """Queue a run for (spider, run_date). Returns (run, created).

    Safe to call any number of times, concurrently: the UNIQUE constraint
    makes every call after the first return the existing row.
    """
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            INSERT INTO runs (spider, run_date) VALUES (%s, %s)
            ON CONFLICT (spider, run_date) DO NOTHING
            RETURNING *
            """,
            (spider, run_date),
        )
        row = await cur.fetchone()
        if row is not None:
            return row, True
        cur = await conn.execute(
            "SELECT * FROM runs WHERE spider = %s AND run_date = %s",
            (spider, run_date),
        )
        return await cur.fetchone(), False


async def enqueue_daily(
    pool: AsyncConnectionPool, spiders: list[str], run_date: datetime.date
) -> int:
    """Enqueue today's run for every spider; returns how many were new."""
    created = 0
    for spider in spiders:
        _, was_created = await enqueue_run(pool, spider, run_date)
        created += was_created
    return created


async def claim_next_run(pool: AsyncConnectionPool) -> dict[str, Any] | None:
    """Atomically claim one queued run, or return None.

    SKIP LOCKED means concurrent workers never block on, or double-claim,
    the same row.
    """
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            UPDATE runs
            SET status = 'running', attempt = attempt + 1, started_at = now()
            WHERE id = (
                SELECT id FROM runs
                WHERE status = 'queued' AND next_attempt_at <= now()
                ORDER BY next_attempt_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """
        )
        return await cur.fetchone()


async def reap_stale_runs(
    pool: AsyncConnectionPool, *, stale_seconds: float
) -> list[dict[str, Any]]:
    """Requeue (or fail) runs stuck in 'running' because a worker died mid-run.

    execute_run kills any crawl at RUN_TIMEOUT_SECONDS, so a run that has
    been 'running' longer than that (plus a grace period) cannot still be
    alive — without this, a crashed worker would strand the run forever and
    UNIQUE (spider, run_date) would block re-enqueueing it.
    """
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            UPDATE runs
            SET status = CASE
                    WHEN attempt >= max_attempts THEN 'failed'
                    ELSE 'queued'
                END,
                error = 'reaped: worker died mid-run',
                next_attempt_at = now(),
                finished_at = CASE
                    WHEN attempt >= max_attempts THEN now()
                    ELSE NULL
                END
            WHERE status = 'running'
              AND started_at < now() - %s * interval '1 second'
            RETURNING *
            """,
            (stale_seconds,),
        )
        return await cur.fetchall()


async def finish_run(
    pool: AsyncConnectionPool,
    run_id: int,
    *,
    attempt: int,
    ok: bool,
    items_scraped: int,
    error: str | None = None,
) -> dict[str, Any]:
    """Mark a run finished; failed runs are re-queued until max_attempts.

    Only the attempt that claimed the run may finish it. A bare status check
    is not enough: after a reap and re-claim the row is 'running' again, and
    a slow-but-alive first worker would otherwise overwrite the newer
    attempt's work. Late, duplicate or stale-attempt reports leave the row
    untouched.
    """
    async with pool.connection() as conn:
        if ok:
            cur = await conn.execute(
                """
                UPDATE runs
                SET status = 'succeeded', items_scraped = %s, error = NULL,
                    finished_at = now()
                WHERE id = %s AND status = 'running' AND attempt = %s
                RETURNING *
                """,
                (items_scraped, run_id, attempt),
            )
        else:
            cur = await conn.execute(
                """
                UPDATE runs
                SET status = CASE
                        WHEN attempt >= max_attempts THEN 'failed'
                        ELSE 'queued'
                    END,
                    error = %s,
                    items_scraped = %s,
                    next_attempt_at = now() + %s * interval '1 second',
                    finished_at = CASE
                        WHEN attempt >= max_attempts THEN now()
                        ELSE NULL
                    END
                WHERE id = %s AND status = 'running' AND attempt = %s
                RETURNING *
                """,
                (error, items_scraped, RETRY_DELAY_SECONDS, run_id, attempt),
            )
        row = await cur.fetchone()
    if row is None:
        # The run was already finished, reaped, or re-claimed by a newer
        # attempt: return it untouched. get_run raises RunNotFound if the id
        # never existed.
        return await get_run(pool, run_id)
    return row


async def get_run(pool: AsyncConnectionPool, run_id: int) -> dict[str, Any]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM runs WHERE id = %s", (run_id,))
        row = await cur.fetchone()
    if row is None:
        raise RunNotFound(f"run {run_id} does not exist")
    return row


async def list_runs(
    pool: AsyncConnectionPool,
    *,
    spider: str | None,
    status: str | None,
    limit: int,
    before_id: int | None,
) -> dict[str, Any]:
    """Run history with keyset pagination, newest first."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT * FROM runs
            WHERE (%(spider)s::text IS NULL OR spider = %(spider)s)
              AND (%(status)s::text IS NULL OR status = %(status)s)
              AND (%(before_id)s::bigint IS NULL OR id < %(before_id)s)
            ORDER BY id DESC
            LIMIT %(limit)s
            """,
            {"spider": spider, "status": status, "before_id": before_id, "limit": limit},
        )
        entries = await cur.fetchall()
    next_before_id = entries[-1]["id"] if len(entries) == limit else None
    return {"runs": entries, "next_before_id": next_before_id}


async def list_items(
    pool: AsyncConnectionPool,
    *,
    spider: str | None,
    run_date: datetime.date | None,
    run_id: int | None,
    limit: int,
    before_id: int | None,
) -> dict[str, Any]:
    """Scraped data with keyset pagination, newest first."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT id, run_id, spider, run_date, data, created_at FROM items
            WHERE (%(spider)s::text IS NULL OR spider = %(spider)s)
              AND (%(run_date)s::date IS NULL OR run_date = %(run_date)s)
              AND (%(run_id)s::bigint IS NULL OR run_id = %(run_id)s)
              AND (%(before_id)s::bigint IS NULL OR id < %(before_id)s)
            ORDER BY id DESC
            LIMIT %(limit)s
            """,
            {
                "spider": spider,
                "run_date": run_date,
                "run_id": run_id,
                "before_id": before_id,
                "limit": limit,
            },
        )
        entries = await cur.fetchall()
    next_before_id = entries[-1]["id"] if len(entries) == limit else None
    return {"items": entries, "next_before_id": next_before_id}


async def latest_successful_items(
    pool: AsyncConnectionPool, spider: str, *, limit: int
) -> dict[str, Any]:
    """Items from the most recent succeeded run of a spider."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT id FROM runs
            WHERE spider = %s AND status = 'succeeded'
            ORDER BY run_date DESC
            LIMIT 1
            """,
            (spider,),
        )
        run = await cur.fetchone()
    if run is None:
        return {"items": [], "next_before_id": None, "run_id": None}
    result = await list_items(
        pool, spider=spider, run_date=None, run_id=run["id"], limit=limit, before_id=None
    )
    result["run_id"] = run["id"]
    return result
