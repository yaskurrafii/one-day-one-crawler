"""Worker execution: subprocess handling, retries, timeout, scheduling.

build_command is swapped for tiny inline scripts so these tests exercise the
real subprocess path without crawling anything.
"""

import datetime
import sys

import pytest

from app import domain, worker
from app.db import database_url

TODAY = datetime.date(2026, 12, 15)


async def claimed_run(pool, spider="quotes"):
    await domain.enqueue_run(pool, spider, TODAY)
    return await domain.claim_next_run(pool)


def fake_items_command(run_id: int, count: int = 3) -> list[str]:
    script = (
        "import psycopg\n"
        f"conn = psycopg.connect({database_url()!r}, autocommit=True)\n"
        "cur = conn.cursor()\n"
        f"for i in range({count}):\n"
        "    cur.execute(\n"
        "        \"INSERT INTO items (run_id, spider, run_date, fingerprint, data)\"\n"
        "        \" VALUES (%s, 'quotes', '2026-12-15', %s, '{}')\",\n"
        f"        ({run_id}, f'fp{{i}}'),\n"
        "    )\n"
    )
    return [sys.executable, "-c", script]


async def test_successful_run_records_item_count(pool, monkeypatch):
    run = await claimed_run(pool)
    monkeypatch.setattr(worker, "build_command", lambda r: fake_items_command(r["id"]))

    await worker.execute_run(pool, run)

    done = await domain.get_run(pool, run["id"])
    assert done["status"] == "succeeded"
    assert done["items_scraped"] == 3


async def test_failing_run_is_requeued_with_error(pool, monkeypatch):
    run = await claimed_run(pool)
    monkeypatch.setattr(
        worker,
        "build_command",
        lambda r: [sys.executable, "-c", "import sys; print('boom'); sys.exit(1)"],
    )

    await worker.execute_run(pool, run)

    done = await domain.get_run(pool, run["id"])
    assert done["status"] == "queued"
    assert "boom" in done["error"]


async def test_hung_run_times_out_and_is_requeued(pool, monkeypatch):
    run = await claimed_run(pool)
    monkeypatch.setattr(worker, "RUN_TIMEOUT_SECONDS", 0.5)
    monkeypatch.setattr(
        worker,
        "build_command",
        lambda r: [sys.executable, "-c", "import time; time.sleep(30)"],
    )

    await worker.execute_run(pool, run)

    done = await domain.get_run(pool, run["id"])
    assert done["status"] == "queued"
    assert "timed out" in done["error"]


async def test_scheduler_tick_is_idempotent(pool, monkeypatch):
    monkeypatch.setattr(worker, "SCHEDULE_UTC_HOUR", 0)

    await worker.scheduler_tick(pool, {"quotes", "books"})
    await worker.scheduler_tick(pool, {"quotes", "books"})

    page = await domain.list_runs(
        pool, spider=None, status=None, limit=50, before_id=None
    )
    assert len(page["runs"]) == 2


@pytest.mark.network
async def test_quotes_spider_end_to_end(pool):
    """Full stack against the real sandbox site. Run via `make test-e2e`."""
    run = await claimed_run(pool, "quotes")

    await worker.execute_run(pool, run)

    done = await domain.get_run(pool, run["id"])
    assert done["status"] == "succeeded"
    assert done["items_scraped"] > 0
