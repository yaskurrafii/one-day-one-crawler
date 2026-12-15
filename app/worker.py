"""Worker: claims queued runs, executes Scrapy as a subprocess, records results.

Also hosts the daily scheduler: every tick it (idempotently) enqueues today's
run for every discovered spider once the configured UTC hour has passed —
UNIQUE (spider, run_date) makes double-scheduling impossible, so this loop
needs no state of its own and any number of workers can run in parallel.
"""

import asyncio
import datetime
import logging
import os
import sys
from typing import Any

from psycopg_pool import AsyncConnectionPool

from . import domain
from .db import REPO_ROOT, create_pool, run_migrations
from .registry import discover_spiders

POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "3"))
RUN_TIMEOUT_SECONDS = float(os.environ.get("RUN_TIMEOUT_SECONDS", "600"))
SCHEDULE_UTC_HOUR = int(os.environ.get("SCHEDULE_UTC_HOUR", "0"))
ERROR_TAIL_CHARS = 2000
# A run older than timeout + grace cannot still be alive; see reap_stale_runs.
# ponytail: the threshold derives from THIS worker's RUN_TIMEOUT_SECONDS, so
# workers configured with different timeouts would disagree about staleness —
# move the deadline onto the run row at claim time if mixed fleets ever exist.
STALE_GRACE_SECONDS = 60

log = logging.getLogger("worker")


def build_command(run: dict[str, Any]) -> list[str]:
    """Scrapy runs in its own process: crash isolation, and the platform
    stays alive no matter what a spider does."""
    return [
        sys.executable,
        "-m",
        "scrapy",
        "crawl",
        run["spider"],
        "-s",
        f"RUN_ID={run['id']}",
    ]


async def count_items(pool: AsyncConnectionPool, run_id: int) -> int:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM items WHERE run_id = %s", (run_id,)
        )
        return (await cur.fetchone())["n"]


async def execute_run(pool: AsyncConnectionPool, run: dict[str, Any]) -> None:
    log.info(
        "run %s: crawling '%s' (attempt %s/%s)",
        run["id"],
        run["spider"],
        run["attempt"],
        run["max_attempts"],
    )
    proc = await asyncio.create_subprocess_exec(
        *build_command(run),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        cwd=REPO_ROOT,
    )
    try:
        output, _ = await asyncio.wait_for(proc.communicate(), timeout=RUN_TIMEOUT_SECONDS)
        ok = proc.returncode == 0
        error = None if ok else output.decode(errors="replace")[-ERROR_TAIL_CHARS:]
    except TimeoutError:
        proc.kill()
        await proc.wait()
        ok = False
        error = f"timed out after {RUN_TIMEOUT_SECONDS}s"

    items = await count_items(pool, run["id"])
    result = await domain.finish_run(
        pool, run["id"], attempt=run["attempt"], ok=ok, items_scraped=items, error=error
    )
    log.info("run %s: %s (%s items)", run["id"], result["status"], items)


async def scheduler_tick(pool: AsyncConnectionPool, spiders: set[str]) -> None:
    now = datetime.datetime.now(datetime.UTC)
    if now.hour < SCHEDULE_UTC_HOUR:
        return
    created = await domain.enqueue_daily(pool, sorted(spiders), now.date())
    if created:
        log.info("scheduled %d run(s) for %s", created, now.date())


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    pool = await create_pool()
    await run_migrations(pool)
    spiders = discover_spiders()
    log.info("worker up — %d spider(s): %s", len(spiders), ", ".join(sorted(spiders)))
    try:
        while True:
            try:
                await scheduler_tick(pool, spiders)
                stale = await domain.reap_stale_runs(
                    pool, stale_seconds=RUN_TIMEOUT_SECONDS + STALE_GRACE_SECONDS
                )
                for row in stale:
                    log.warning(
                        "run %s: reaped stale '%s' (worker died mid-run?)",
                        row["id"],
                        row["spider"],
                    )
                run = await domain.claim_next_run(pool)
                if run is None:
                    await asyncio.sleep(POLL_SECONDS)
                    continue
                await execute_run(pool, run)
            except Exception:
                # One bad tick (DB blip, bookkeeping error) must not kill the
                # loop permanently.
                log.exception("worker tick failed; retrying in %ss", POLL_SECONDS)
                await asyncio.sleep(POLL_SECONDS)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
