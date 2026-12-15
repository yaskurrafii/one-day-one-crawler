"""Shared fixtures. Lives at the repo root so `app` and `crawlers` import."""

import os

import psycopg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.db import create_pool, database_url, run_migrations
from app.main import create_app

TEST_API_KEY = "test-key"


def _test_database_url() -> str:
    """A `_test` sibling of the app DSN, so tests can never touch dev data.

    Underscore-prefixed on purpose: a `test_`-named helper gets collected as
    a test case the moment another test module imports it. Only the database
    name changes — connection parameters (sslmode, timeouts, …) survive.
    """
    explicit = os.environ.get("TEST_DATABASE_URL")
    if explicit:
        return explicit
    base, _, last = database_url().rpartition("/")
    name, sep, query = last.partition("?")
    return f"{base}/{name}_test{sep}{query}"


@pytest.fixture(scope="session")
def _test_database() -> str:
    dsn = _test_database_url()
    dbname = dsn.rpartition("/")[2].split("?")[0]
    if not dbname.endswith("_test"):
        pytest.exit(f"refusing to run tests against non-test database '{dbname}'")
    try:
        with psycopg.connect(database_url(), connect_timeout=2, autocommit=True) as conn:
            cur = conn.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)
            )
            if cur.fetchone() is None:
                conn.execute(f'CREATE DATABASE "{dbname}"')
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL unavailable — run `make db-up` or set DATABASE_URL")
    return dsn


@pytest_asyncio.fixture
async def pool(_test_database, monkeypatch):
    # Point everything — including crawl subprocesses, which inherit the
    # environment — at the test database, never at the dev stack's.
    monkeypatch.setenv("DATABASE_URL", _test_database)
    pool = await create_pool()
    await run_migrations(pool)
    async with pool.connection() as conn:
        # Plain TRUNCATE, no identity restart: a stray writer from outside
        # the tests must never land on a reused id.
        await conn.execute("TRUNCATE runs, items CASCADE")
    yield pool
    await pool.close()


def build_test_app(pool):
    app = create_app()
    # Lifespan doesn't run under ASGITransport; wire state by hand and stub
    # spider discovery so API tests don't depend on Scrapy.
    app.state.pool = pool
    app.state.spiders = {"quotes", "books"}
    return app


@pytest_asyncio.fixture
async def client(pool, monkeypatch):
    # Auth fails closed, so the default test client is a configured,
    # authenticated one; auth tests override env/headers per request.
    monkeypatch.setenv("API_KEY", TEST_API_KEY)
    async with AsyncClient(
        transport=ASGITransport(app=build_test_app(pool)),
        base_url="http://test",
        headers={"X-API-Key": TEST_API_KEY},
    ) as c:
        yield c


@pytest_asyncio.fixture
async def anon_client(pool, monkeypatch):
    """Sends no X-API-Key header at all — for auth and public-read tests."""
    monkeypatch.setenv("API_KEY", TEST_API_KEY)
    async with AsyncClient(
        transport=ASGITransport(app=build_test_app(pool)), base_url="http://test"
    ) as c:
        yield c
