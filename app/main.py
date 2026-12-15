"""FastAPI app assembly."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from . import domain
from .db import create_pool, run_migrations
from .registry import discover_spiders
from .routes import router


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    pool = await create_pool()
    await run_migrations(pool)
    app.state.pool = pool
    app.state.spiders = discover_spiders()
    yield
    await pool.close()


def create_app() -> FastAPI:
    app = FastAPI(
        title="one-day-one-crawler",
        version="1.0.0",
        description=(
            "A tiny crawler platform: add one Scrapy spider a day, "
            "the platform schedules, runs, retries and serves the data."
        ),
        lifespan=lifespan,
    )
    app.include_router(router)

    @app.exception_handler(domain.DomainError)
    async def domain_error_handler(
        request: Request, exc: domain.DomainError
    ) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        try:
            async with app.state.pool.connection() as conn:
                await conn.execute("SELECT 1")
        except Exception as exc:
            raise HTTPException(status_code=503, detail="database unreachable") from exc
        return {"status": "ok"}

    return app


app = create_app()
