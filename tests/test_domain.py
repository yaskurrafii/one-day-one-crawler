"""Queue semantics: idempotent enqueue, race-safe claim, retry on failure."""

import asyncio
import datetime

from app import domain

TODAY = datetime.date(2026, 12, 15)


async def claim_ignoring_backoff(pool):
    """Clear retry backoff so tests don't have to wait a minute."""
    async with pool.connection() as conn:
        await conn.execute("UPDATE runs SET next_attempt_at = now() WHERE status = 'queued'")
    return await domain.claim_next_run(pool)


async def test_enqueue_is_idempotent(pool):
    run1, created1 = await domain.enqueue_run(pool, "quotes", TODAY)
    run2, created2 = await domain.enqueue_run(pool, "quotes", TODAY)

    assert created1 is True
    assert created2 is False
    assert run1["id"] == run2["id"]


async def test_concurrent_enqueues_create_exactly_one_run(pool):
    results = await asyncio.gather(
        *[domain.enqueue_run(pool, "quotes", TODAY) for _ in range(10)]
    )

    assert sum(created for _, created in results) == 1
    assert len({run["id"] for run, _ in results}) == 1


async def test_enqueue_daily_counts_only_new_runs(pool):
    first = await domain.enqueue_daily(pool, ["quotes", "books"], TODAY)
    second = await domain.enqueue_daily(pool, ["quotes", "books"], TODAY)

    assert first == 2
    assert second == 0


async def test_claim_marks_running_and_empty_queue_returns_none(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)

    run = await domain.claim_next_run(pool)

    assert run["status"] == "running"
    assert run["attempt"] == 1
    assert await domain.claim_next_run(pool) is None


async def test_concurrent_claims_never_double_claim(pool):
    for i in range(5):
        await domain.enqueue_run(pool, f"spider{i}", TODAY)

    claims = await asyncio.gather(*[domain.claim_next_run(pool) for _ in range(8)])

    claimed = [c for c in claims if c is not None]
    assert len(claimed) == 5
    assert len({c["id"] for c in claimed}) == 5


async def test_finish_success_records_items(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    run = await domain.claim_next_run(pool)

    done = await domain.finish_run(
        pool, run["id"], attempt=run["attempt"], ok=True, items_scraped=42
    )

    assert done["status"] == "succeeded"
    assert done["items_scraped"] == 42
    assert done["finished_at"] is not None
    assert done["error"] is None


async def test_failed_run_backs_off_before_retry(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    run = await domain.claim_next_run(pool)

    requeued = await domain.finish_run(
        pool, run["id"], attempt=run["attempt"], ok=False, items_scraped=0, error="boom"
    )

    assert requeued["status"] == "queued"
    # next_attempt_at is in the future, so an immediate claim finds nothing.
    assert await domain.claim_next_run(pool) is None


async def test_failed_run_requeues_until_max_attempts(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)

    result = None
    for attempt in range(1, 4):
        run = await claim_ignoring_backoff(pool)
        assert run is not None
        assert run["attempt"] == attempt
        result = await domain.finish_run(
            pool, run["id"], attempt=run["attempt"], ok=False, items_scraped=0, error="boom"
        )

    assert result["status"] == "failed"
    assert result["error"] == "boom"
    assert await claim_ignoring_backoff(pool) is None


async def test_late_finish_never_resurrects_a_finished_run(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    run = await domain.claim_next_run(pool)
    await domain.finish_run(pool, run["id"], attempt=run["attempt"], ok=True, items_scraped=42)

    late = await domain.finish_run(
        pool,
        run["id"],
        attempt=run["attempt"],
        ok=False,
        items_scraped=0,
        error="late duplicate report",
    )

    assert late["status"] == "succeeded"
    assert late["items_scraped"] == 42
    assert late["error"] is None


async def test_slow_worker_from_older_attempt_cannot_finish_newer_attempt(pool):
    """The reaper's own scenario: worker 1 was only slow, not dead."""
    await domain.enqueue_run(pool, "quotes", TODAY)
    first = await domain.claim_next_run(pool)  # attempt 1
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET started_at = now() - interval '1 hour' WHERE id = %s",
            (first["id"],),
        )
    await domain.reap_stale_runs(pool, stale_seconds=600)
    second = await domain.claim_next_run(pool)  # attempt 2, running

    # Worker 1 finally reports "success" with its own partial item count.
    stale_report = await domain.finish_run(
        pool, first["id"], attempt=first["attempt"], ok=True, items_scraped=7
    )

    assert stale_report["status"] == "running"  # untouched; attempt 2 owns it
    assert stale_report["attempt"] == 2

    done = await domain.finish_run(
        pool, second["id"], attempt=second["attempt"], ok=True, items_scraped=99
    )
    assert done["status"] == "succeeded"
    assert done["items_scraped"] == 99


async def test_reaper_requeues_stale_running_run(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    run = await domain.claim_next_run(pool)
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET started_at = now() - interval '1 hour' WHERE id = %s",
            (run["id"],),
        )

    reaped = await domain.reap_stale_runs(pool, stale_seconds=600)

    assert [r["id"] for r in reaped] == [run["id"]]
    assert reaped[0]["status"] == "queued"
    # And it is immediately claimable again.
    assert (await domain.claim_next_run(pool))["id"] == run["id"]


async def test_reaper_leaves_fresh_running_runs_alone(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    await domain.claim_next_run(pool)

    assert await domain.reap_stale_runs(pool, stale_seconds=600) == []


async def test_reaper_fails_stale_run_at_max_attempts(pool):
    await domain.enqueue_run(pool, "quotes", TODAY)
    for _ in range(2):
        run = await claim_ignoring_backoff(pool)
        await domain.finish_run(
            pool, run["id"], attempt=run["attempt"], ok=False, items_scraped=0, error="boom"
        )
    run = await claim_ignoring_backoff(pool)  # attempt 3 of 3
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET started_at = now() - interval '1 hour' WHERE id = %s",
            (run["id"],),
        )

    reaped = await domain.reap_stale_runs(pool, stale_seconds=600)

    assert reaped[0]["status"] == "failed"
    assert await claim_ignoring_backoff(pool) is None
