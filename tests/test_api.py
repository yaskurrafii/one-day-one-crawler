"""HTTP contract: trigger idempotency, pagination, auth, validation."""

import datetime

from psycopg.types.json import Json

from app import domain
from app.routes import utc_today

TODAY = datetime.date(2026, 12, 15)
YESTERDAY = datetime.date(2026, 12, 14)


async def insert_items(pool, run_id, spider, run_date, n):
    async with pool.connection() as conn:
        for i in range(n):
            await conn.execute(
                "INSERT INTO items (run_id, spider, run_date, fingerprint, data)"
                " VALUES (%s, %s, %s, %s, %s)",
                (run_id, spider, run_date, f"fp{i}", Json({"i": i})),
            )


async def make_succeeded_run(pool, spider, run_date):
    run, _ = await domain.enqueue_run(pool, spider, run_date)
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = 'succeeded' WHERE id = %s", (run["id"],)
        )
    return run["id"]


async def test_healthz(client):
    resp = await client.get("/healthz")
    assert resp.status_code == 200


async def test_list_spiders_shows_discovered_spiders(client):
    resp = await client.get("/spiders")

    assert resp.status_code == 200
    names = [s["name"] for s in resp.json()]
    assert names == ["books", "quotes"]
    assert all(s["last_run"] is None for s in resp.json())


async def test_trigger_run_created_then_replayed(client):
    first = await client.post("/spiders/quotes/runs")
    second = await client.post("/spiders/quotes/runs")

    assert first.status_code == 201
    assert first.json()["created"] is True
    assert second.status_code == 200
    assert second.json()["created"] is False
    assert first.json()["run"]["id"] == second.json()["run"]["id"]


async def test_trigger_run_with_explicit_date(client):
    yesterday = (utc_today() - datetime.timedelta(days=1)).isoformat()

    resp = await client.post("/spiders/quotes/runs", json={"run_date": yesterday})

    assert resp.status_code == 201
    assert resp.json()["run"]["run_date"] == yesterday


async def test_future_and_ancient_run_dates_are_rejected(client):
    future = (utc_today() + datetime.timedelta(days=1)).isoformat()

    for run_date in (future, "1900-01-01", "0001-01-01", "9999-12-31"):
        resp = await client.post("/spiders/quotes/runs", json={"run_date": run_date})
        assert resp.status_code == 422, run_date


async def test_trigger_unknown_spider_returns_404(client):
    resp = await client.post("/spiders/nope/runs")
    assert resp.status_code == 404


async def test_invalid_run_date_returns_422(client):
    resp = await client.post("/spiders/quotes/runs", json={"run_date": "not-a-date"})
    assert resp.status_code == 422


async def test_run_detail_and_listing(client):
    created = (await client.post("/spiders/quotes/runs")).json()["run"]

    detail = await client.get(f"/runs/{created['id']}")
    listing = await client.get("/runs", params={"spider": "quotes"})
    missing = await client.get("/runs/999999")

    assert detail.status_code == 200
    assert detail.json()["status"] == "queued"
    assert [r["id"] for r in listing.json()["runs"]] == [created["id"]]
    assert missing.status_code == 404


async def test_items_keyset_pagination(client, pool):
    run_id = await make_succeeded_run(pool, "quotes", TODAY)
    await insert_items(pool, run_id, "quotes", TODAY, 5)

    seen = []
    before_id = None
    while True:
        params = {"spider": "quotes", "limit": 2}
        if before_id:
            params["before_id"] = before_id
        page = (await client.get("/items", params=params)).json()
        seen.extend(item["id"] for item in page["items"])
        before_id = page["next_before_id"]
        if before_id is None:
            break

    assert len(seen) == 5
    assert len(set(seen)) == 5
    assert seen == sorted(seen, reverse=True)


async def test_latest_items_returns_only_newest_successful_run(client, pool):
    old_run = await make_succeeded_run(pool, "quotes", YESTERDAY)
    new_run = await make_succeeded_run(pool, "quotes", TODAY)
    await insert_items(pool, old_run, "quotes", YESTERDAY, 3)
    await insert_items(pool, new_run, "quotes", TODAY, 2)

    resp = await client.get("/spiders/quotes/items/latest")

    body = resp.json()
    assert body["run_id"] == new_run
    assert len(body["items"]) == 2
    assert all(item["run_id"] == new_run for item in body["items"])


async def test_api_key_required_when_configured(client, monkeypatch):
    monkeypatch.setenv("API_KEY", "sekrit")

    stale_default = await client.post("/spiders/quotes/runs")  # client's test-key
    wrong = await client.post("/spiders/quotes/runs", headers={"X-API-Key": "nope"})
    allowed = await client.post("/spiders/quotes/runs", headers={"X-API-Key": "sekrit"})

    assert stale_default.status_code == 401
    assert wrong.status_code == 401
    assert allowed.status_code == 201


async def test_unset_api_key_fails_closed(client, monkeypatch):
    monkeypatch.delenv("API_KEY")

    resp = await client.post("/spiders/quotes/runs")

    assert resp.status_code == 503


async def test_reads_do_not_require_api_key(anon_client, monkeypatch):
    monkeypatch.setenv("API_KEY", "sekrit")

    # No X-API-Key header at all — reads are deliberately public.
    resp = await anon_client.get("/runs")

    assert resp.status_code == 200


async def test_non_ascii_api_key_is_401_not_500(client, monkeypatch):
    monkeypatch.setenv("API_KEY", "sekrit")

    # Send as latin-1 bytes — exactly what a raw HTTP client can put on the
    # wire; the server decodes it to a non-ASCII str.
    resp = await client.post(
        "/spiders/quotes/runs",
        headers={b"X-API-Key": "ü-nope".encode("latin-1")},
    )

    assert resp.status_code == 401


async def test_invalid_status_filter_returns_422(client):
    resp = await client.get("/runs", params={"status": "exploded"})

    assert resp.status_code == 422
