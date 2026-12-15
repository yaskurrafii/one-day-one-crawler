"""Scrapy settings — polite by default.

Every spider inherits robots.txt compliance, autothrottling and a low
per-domain concurrency. A spider that needs to be ruder than this should
not exist in this repo.
"""

BOT_NAME = "one_day_one_crawler"

SPIDER_MODULES = ["crawlers.spiders"]
NEWSPIDER_MODULE = "crawlers.spiders"

USER_AGENT = "one-day-one-crawler (+https://github.com/yaskurrafii/one-day-one-crawler)"

ROBOTSTXT_OBEY = True
CONCURRENT_REQUESTS_PER_DOMAIN = 4
DOWNLOAD_DELAY = 0.25
AUTOTHROTTLE_ENABLED = True

ITEM_PIPELINES = {
    "crawlers.pipelines.PostgresPipeline": 300,
}

TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
FEED_EXPORT_ENCODING = "utf-8"
LOG_LEVEL = "INFO"
