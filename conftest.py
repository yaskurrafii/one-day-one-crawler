"""Shared fixtures. Lives at the repo root so `app` and `crawlers` import."""

import psycopg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.db import create_pool, database_url, run_migrations
from app.main import create_app


@pytest.fixture(scope="session")
def _database_available() -> None:
    try:
        psycopg.connect(database_url(), connect_timeout=2).close()
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL unavailable — run `make db-up` or set DATABASE_URL")


@pytest_asyncio.fixture
async def pool(_database_available):
    pool = await create_pool()
    await run_migrations(pool)
    async with pool.connection() as conn:
        await conn.execute("TRUNCATE runs, items RESTART IDENTITY CASCADE")
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def client(pool, monkeypatch):
    # Auth fails closed, so the default test client is a configured,
    # authenticated one; auth tests override env/headers per request.
    monkeypatch.setenv("API_KEY", "test-key")
    app = create_app()
    # Lifespan doesn't run under ASGITransport; wire state by hand and stub
    # spider discovery so API tests don't depend on Scrapy.
    app.state.pool = pool
    app.state.spiders = {"quotes", "books"}
    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-API-Key": "test-key"},
    ) as c:
        yield c
