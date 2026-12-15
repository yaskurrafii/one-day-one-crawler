"""Spider discovery via Scrapy's own loader — the filesystem is the registry.

Dropping a new file into crawlers/spiders/ is all it takes for a spider to
show up in the API and in the daily schedule. No database row, no config.
"""

import os


def discover_spiders() -> set[str]:
    os.environ.setdefault("SCRAPY_SETTINGS_MODULE", "crawlers.settings")

    # Imported lazily so the API tests can stub app.state.spiders without
    # paying for (or depending on) a Scrapy import.
    from scrapy.spiderloader import SpiderLoader
    from scrapy.utils.project import get_project_settings

    loader = SpiderLoader.from_settings(get_project_settings())
    return set(loader.list())
