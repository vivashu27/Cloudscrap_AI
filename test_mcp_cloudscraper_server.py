"""Self-checks for the CloudScraper MCP server. No network access.

Run with `python test_mcp_cloudscraper_server.py` or `pytest`.
"""

from __future__ import annotations

import os
import tempfile
import threading
import time

import requests

import mcp_cloudscraper_server as mod
from mcp_cloudscraper_server import CloudScraper, normalize_url, parse_urls_from_input


class FakeResponse:
    def __init__(self, body: bytes, content_type: str = "text/html; charset=utf-8", status: int = 200):
        self.status_code = status
        self.headers = {"Content-Type": content_type}
        self.encoding = "utf-8"
        self._body = body

    def iter_content(self, chunk_size):
        for i in range(0, len(self._body), chunk_size):
            yield self._body[i:i + chunk_size]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, pages):
        self.pages = pages
        self.requested = []
        self._lock = threading.Lock()

    def get(self, url, timeout=None, stream=False):
        with self._lock:
            self.requested.append(url)
        if url not in self.pages:
            raise requests.RequestException(f"no such page: {url}")
        return FakeResponse(self.pages[url])


PAGES = {
    "https://example.com": b'<a href="/a">a</a><a href="https://other.com/x">off</a><a href="/gone">404</a>',
    "https://example.com/a": b'<a href="/b">b</a> https://bucket.s3.us-east-1.amazonaws.com/key',
    "https://example.com/b": (
        b"https://bucket.s3.us-east-1.amazonaws.com/key "
        b"https://acct.blob.core.windows.net/c/o "
        b"https://space.nyc3.digitaloceanspaces.com/o "
        b"https://files.storage.googleapis.com/o"
    ),
}


def test_normalize_url():
    assert normalize_url("example.com") == "https://example.com"
    assert normalize_url("  http://example.com  ") == "http://example.com"
    assert normalize_url("   ") is None


def test_parse_urls_from_input():
    assert parse_urls_from_input("example.com") == ["https://example.com"]
    assert parse_urls_from_input(["a.com", "https://b.com"]) == ["https://a.com", "https://b.com"]
    assert parse_urls_from_input("a.com\n# comment\n\nb.com") == ["https://a.com", "https://b.com"]
    assert parse_urls_from_input("") == []

    with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as f:
        f.write("# list\nhttps://a.com\n\nb.com\n")
        path = f.name
    try:
        assert parse_urls_from_input(path) == ["https://a.com", "https://b.com"]
    finally:
        os.unlink(path)


def test_regional_s3_and_gcs_are_matched():
    scraper = CloudScraper(session=FakeSession({}))
    scraper._scan_body(
        "https://b.s3.amazonaws.com/k https://b.s3.eu-west-1.amazonaws.com/k "
        "https://b.s3-us-west-2.amazonaws.com/k https://x.storage.googleapis.com/k "
        "https://notamazon.example.com/k",
        "page",
    )
    found = {m.url for m in scraper._matches}
    assert found == {
        "https://b.s3.amazonaws.com/k",
        "https://b.s3.eu-west-1.amazonaws.com/k",
        "https://b.s3-us-west-2.amazonaws.com/k",
        "https://x.storage.googleapis.com/k",
    }


def test_crawl_dedupes_stays_on_host_and_terminates():
    session = FakeSession(PAGES)
    scraper = CloudScraper(max_depth=3, workers=4, session=session)
    matches = scraper.run_for_target("example.com")

    # The S3 URL appears on two pages but is reported once.
    assert sorted(m.url for m in matches) == [
        "https://acct.blob.core.windows.net/c/o",
        "https://bucket.s3.us-east-1.amazonaws.com/key",
        "https://files.storage.googleapis.com/o",
        "https://space.nyc3.digitaloceanspaces.com/o",
    ]
    assert {m.service for m in matches} == {
        "AWS S3", "Azure Blob", "DigitalOcean Spaces", "Google Cloud Storage",
    }
    # Off-host links are never fetched; a failing page does not stop the crawl.
    assert not any("other.com" in u for u in session.requested)
    assert len(session.requested) == len(set(session.requested)) == 4

    # Re-running the same instance resets state instead of accumulating.
    assert len(scraper.run_for_target("example.com")) == len(matches)


def test_depth_limit_stops_crawl():
    session = FakeSession(PAGES)
    matches = CloudScraper(max_depth=1, workers=2, session=session).run_for_target("example.com")
    assert [m.url for m in matches] == ["https://bucket.s3.us-east-1.amazonaws.com/key"]
    assert "https://example.com/b" not in session.requested


def test_body_is_capped():
    original = mod.MAX_BODY_BYTES
    mod.MAX_BODY_BYTES = 64
    try:
        body = b"x" * 200 + b" https://late.s3.amazonaws.com/k"
        scraper = CloudScraper(workers=1, session=FakeSession({"https://example.com": body}))
        assert scraper.run_for_target("example.com") == []
    finally:
        mod.MAX_BODY_BYTES = original


def test_slow_page_does_not_strand_the_crawl():
    """Regression: idle workers used to exit while a slow page was still in flight,
    leaving its newly discovered links with nobody to fetch them."""
    class SlowSession(FakeSession):
        def get(self, url, timeout=None, stream=False):
            if url == "https://example.com":
                time.sleep(0.5)  # longer than the worker's queue-poll timeout
            return super().get(url, timeout=timeout, stream=stream)

    session = SlowSession(PAGES)
    matches = CloudScraper(max_depth=3, workers=4, session=session).run_for_target("example.com")
    assert "https://example.com/b" in session.requested
    assert len(matches) == 4


def test_max_pages_caps_crawl():
    pages = {f"https://example.com/{i}": f'<a href="/{i + 1}">next</a>'.encode() for i in range(50)}
    pages["https://example.com"] = b'<a href="/0">start</a>'
    session = FakeSession(pages)
    CloudScraper(max_depth=99, workers=2, session=session, max_pages=5).run_for_target("example.com")
    assert len(session.requested) == 5


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"ok {name}")
    print("all checks passed")
