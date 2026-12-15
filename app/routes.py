"""HTTP layer: thin routers that delegate to app.domain."""

import datetime
import logging
import os
import secrets
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel

from . import domain

router = APIRouter()
log = logging.getLogger("api")

DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 100
# How far back a manual trigger may backfill. Anything outside
# [today - window, today] is rejected so the platform can't be used as a
# crawl amplifier by walking arbitrary dates.
MAX_BACKFILL_DAYS = 7

RunStatus = Literal["queued", "running", "succeeded", "failed"]

LimitParam = Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)]
BeforeIdParam = Annotated[int | None, Query(ge=1)]


class RunOut(BaseModel):
    id: int
    spider: str
    run_date: datetime.date
    status: str
    attempt: int
    max_attempts: int
    items_scraped: int
    error: str | None
    next_attempt_at: datetime.datetime
    enqueued_at: datetime.datetime
    started_at: datetime.datetime | None
    finished_at: datetime.datetime | None


class RunPage(BaseModel):
    runs: list[RunOut]
    next_before_id: int | None


class EnqueueRequest(BaseModel):
    run_date: datetime.date | None = None


class EnqueueResult(BaseModel):
    run: RunOut
    created: bool


class ItemOut(BaseModel):
    id: int
    run_id: int
    spider: str
    run_date: datetime.date
    data: dict[str, Any]
    created_at: datetime.datetime


class ItemPage(BaseModel):
    items: list[ItemOut]
    next_before_id: int | None


class LatestItemsPage(ItemPage):
    run_id: int | None


class SpiderOut(BaseModel):
    name: str
    last_run: RunOut | None


def utc_today() -> datetime.date:
    """The scheduler runs on UTC; manual triggers must agree with it."""
    return datetime.datetime.now(datetime.UTC).date()


def get_pool(request: Request) -> AsyncConnectionPool:
    return request.app.state.pool


def known_spiders(request: Request) -> set[str]:
    return request.app.state.spiders


def require_known_spider(request: Request, spider: str) -> None:
    if spider not in known_spiders(request):
        raise domain.UnknownSpider(f"unknown spider '{spider}'")


async def require_api_key(
    x_api_key: Annotated[str | None, Header()] = None,
) -> None:
    """Write-protection for mutating endpoints. Fail closed: a deployment
    that forgot to set API_KEY gets disabled writes and a loud log line,
    never a silently open API."""
    expected = os.environ.get("API_KEY")
    if not expected:
        log.warning("write rejected: API_KEY is not configured on this server")
        raise HTTPException(
            status_code=503,
            detail="API_KEY is not configured on this server; writes are disabled",
        )
    # Compare as bytes: compare_digest raises TypeError on non-ASCII str,
    # which would turn a bad key into a 500 instead of a 401.
    if x_api_key is None or not secrets.compare_digest(
        x_api_key.encode(), expected.encode()
    ):
        raise HTTPException(status_code=401, detail="invalid or missing X-API-Key")


@router.get("/spiders", response_model=list[SpiderOut])
async def list_spiders(request: Request) -> list[dict[str, Any]]:
    pool = get_pool(request)
    out = []
    # ponytail: one query per spider; fine for the handful a daily habit produces.
    for name in sorted(known_spiders(request)):
        page = await domain.list_runs(
            pool, spider=name, status=None, limit=1, before_id=None
        )
        out.append({"name": name, "last_run": page["runs"][0] if page["runs"] else None})
    return out


@router.post(
    "/spiders/{spider}/runs",
    response_model=EnqueueResult,
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
async def trigger_run(
    spider: str,
    request: Request,
    response: Response,
    body: EnqueueRequest | None = None,
) -> dict[str, Any]:
    """Queue a run for a spider. Idempotent per (spider, day):
    re-triggering returns the existing run with status 200."""
    require_known_spider(request, spider)
    today = utc_today()
    run_date = (body.run_date if body else None) or today
    if not (today - datetime.timedelta(days=MAX_BACKFILL_DAYS) <= run_date <= today):
        raise HTTPException(
            status_code=422,
            detail=(
                f"run_date must be within the last {MAX_BACKFILL_DAYS} days"
                " and not in the future"
            ),
        )
    run, created = await domain.enqueue_run(get_pool(request), spider, run_date)
    if not created:
        response.status_code = 200
    return {"run": run, "created": created}


@router.get("/runs", response_model=RunPage)
async def list_runs(
    request: Request,
    spider: str | None = None,
    status: RunStatus | None = None,
    limit: LimitParam = DEFAULT_PAGE_SIZE,
    before_id: BeforeIdParam = None,
) -> dict[str, Any]:
    return await domain.list_runs(
        get_pool(request), spider=spider, status=status, limit=limit, before_id=before_id
    )


@router.get("/runs/{run_id}", response_model=RunOut)
async def get_run(run_id: int, request: Request) -> dict[str, Any]:
    return await domain.get_run(get_pool(request), run_id)


@router.get("/items", response_model=ItemPage)
async def list_items(
    request: Request,
    spider: str | None = None,
    run_date: datetime.date | None = None,
    run_id: int | None = None,
    limit: LimitParam = DEFAULT_PAGE_SIZE,
    before_id: BeforeIdParam = None,
) -> dict[str, Any]:
    return await domain.list_items(
        get_pool(request),
        spider=spider,
        run_date=run_date,
        run_id=run_id,
        limit=limit,
        before_id=before_id,
    )


@router.get("/spiders/{spider}/items/latest", response_model=LatestItemsPage)
async def latest_items(
    spider: str,
    request: Request,
    limit: LimitParam = DEFAULT_PAGE_SIZE,
) -> dict[str, Any]:
    """Items from the most recent successful run — 'the fresh dataset'."""
    require_known_spider(request, spider)
    return await domain.latest_successful_items(get_pool(request), spider, limit=limit)
