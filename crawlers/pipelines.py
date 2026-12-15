"""Writes scraped items to Postgres, tagged with the platform run.

When RUN_ID is absent (someone runs `scrapy crawl foo` by hand) the pipeline
disables itself and items just flow to Scrapy's normal output — handy for
developing a new spider before wiring it into the platform.
"""

import hashlib
import json
import os
from typing import Any

import psycopg
from psycopg.types.json import Json

DEFAULT_DATABASE_URL = "postgresql://crawler:crawler@localhost:5433/crawler"


def fingerprint(data: dict[str, Any]) -> str:
    canonical = json.dumps(data, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


class PostgresPipeline:
    def open_spider(self, spider) -> None:
        self.run_id = spider.settings.get("RUN_ID")
        self.conn: psycopg.Connection | None = None
        if not self.run_id:
            spider.logger.info("no RUN_ID setting — PostgresPipeline disabled")
            return
        self.conn = psycopg.connect(
            os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL), autocommit=True
        )
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT spider, run_date FROM runs WHERE id = %s", (self.run_id,)
            )
            row = cur.fetchone()
        if row is None:
            raise ValueError(f"run {self.run_id} does not exist")
        self.spider_name, self.run_date = row

    def process_item(self, item: dict[str, Any], spider) -> dict[str, Any]:
        if self.conn is None:
            return item
        data = dict(item)
        # ponytail: one INSERT per item; batch if a spider ever yields thousands.
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO items (run_id, spider, run_date, fingerprint, data)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (run_id, fingerprint) DO NOTHING
                """,
                (self.run_id, self.spider_name, self.run_date, fingerprint(data), Json(data)),
            )
        return item

    def close_spider(self, spider) -> None:
        if self.conn is not None:
            self.conn.close()
