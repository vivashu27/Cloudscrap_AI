#!/usr/bin/env python3
"""
Standalone MCP server + CloudScraper implementation.

Exposes a single MCP tool:

  - scan_url(url, depth=5, workers=2, no_verify=False)

Spider URL(s) and search for:
- AWS S3: s3.amazonaws.com and regional endpoints
- Azure Blob: *.blob.core.windows.net
- DigitalOcean Spaces: *.digitaloceanspaces.com
- Google Cloud Storage: *.storage.googleapis.com

Supports multiple input formats:
- Single URL string
- List of URLs
- File path containing URLs (one per line)
- Newline-separated string of URLs
"""

from __future__ import annotations

import os
import queue
import re
import sys
import threading
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple, Union
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from fastmcp import FastMCP


# =========================
# CloudScraper core
# =========================

RESOURCE_PATTERNS = (
    # s3.amazonaws.com, s3.<region>.amazonaws.com, s3-<region>.amazonaws.com,
    # and the virtual-hosted <bucket>. prefix of any of them.
    ("AWS S3", re.compile(r"(?i)(?:https?://)?[a-z0-9.\-]*s3[.\-](?:[a-z0-9\-]+\.)?amazonaws\.com[^\s'\"<>]*")),
    ("Azure Blob", re.compile(r"(?i)(?:https?://)?[a-z0-9.\-]*\.blob\.core\.windows\.net[^\s'\"<>]*")),
    ("DigitalOcean Spaces", re.compile(r"(?i)(?:https?://)?[a-z0-9.\-]*\.digitaloceanspaces\.com[^\s'\"<>]*")),
    ("Google Cloud Storage", re.compile(r"(?i)(?:https?://)?[a-z0-9.\-]*storage\.googleapis\.com[^\s'\"<>]*")),
)

# shortcut: only the first 5MB of a response is scanned, so a crawler that hits a
# large download cannot exhaust memory; raise it if targets serve bigger HTML.
MAX_BODY_BYTES = 5_000_000

# shortcut: hard stop on pages per target so a deep crawl cannot run away inside
# an MCP call; raise it for exhaustive crawls of large sites.
MAX_PAGES = 2000


@dataclass
class ResourceMatch:
    service: str
    url: str
    page: str


@dataclass
class CrawlJob:
    url: str
    depth: int


def normalize_url(raw: str) -> Optional[str]:
    """Add a missing https:// scheme. Returns None for blank input."""
    raw = raw.strip()
    if not raw:
        return None
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw
    return raw


class CloudScraper:
    """Crawl one host and report the cloud-storage URLs embedded in its pages.

    The whole interface is the constructor plus run_for_target(). Each call
    resets internal state, so one instance can be reused for target after
    target; it is not safe to run two targets on one instance concurrently.
    """

    def __init__(
        self,
        max_depth: int = 5,
        workers: int = 2,
        verbose: bool = False,
        verify_tls: bool = True,
        session: Optional[requests.Session] = None,
        max_pages: int = MAX_PAGES,
    ) -> None:
        self.max_depth = max(max_depth, 0)
        self.workers = max(workers, 1)
        self.verbose = verbose
        self.max_pages = max_pages

        if session is None:
            session = requests.Session()
            session.verify = verify_tls
            session.headers.update({"User-Agent": "cloudscraper-mcp/1.0"})
        self.session = session

        self._lock = threading.Lock()
        self._seen: Set[str] = set()
        self._pending = 0
        self._found: Set[Tuple[str, str]] = set()
        self._matches: List[ResourceMatch] = []

    def run_for_target(self, start_url: str) -> List[ResourceMatch]:
        normalized = normalize_url(start_url)
        if not normalized:
            return []

        with self._lock:
            self._seen.clear()
            self._found.clear()
            self._matches.clear()
            self._pending = 0

        target_host = urlparse(normalized).netloc
        q: "queue.Queue[CrawlJob]" = queue.Queue()
        self._enqueue(q, normalized, 0, target_host)

        threads = [
            threading.Thread(target=self._worker, args=(q, target_host), daemon=True)
            for _ in range(self.workers)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        return list(self._matches)

    def _log(self, msg: str) -> None:
        if self.verbose:
            sys.stderr.write(msg + "\n")

    def _enqueue(self, q: "queue.Queue[CrawlJob]", url: str, depth: int, target_host: str) -> None:
        if depth > self.max_depth:
            return
        try:
            parsed = urlparse(url)
        except ValueError:
            return
        if parsed.scheme not in ("http", "https"):
            return
        if parsed.netloc and parsed.netloc != target_host:
            return
        normalized = parsed.geturl()
        with self._lock:
            if normalized in self._seen or len(self._seen) >= self.max_pages:
                return
            self._seen.add(normalized)
            self._pending += 1
        q.put(CrawlJob(url=normalized, depth=depth))

    def _worker(self, q: "queue.Queue[CrawlJob]", target_host: str) -> None:
        while True:
            try:
                job = q.get(timeout=0.2)
            except queue.Empty:
                # _pending counts jobs queued but not yet finished, so an idle
                # worker only exits once no other worker can still produce links.
                with self._lock:
                    if self._pending == 0:
                        return
                continue
            try:
                self._crawl_page(job, q, target_host)
            finally:
                with self._lock:
                    self._pending -= 1

    def _crawl_page(self, job: CrawlJob, q: "queue.Queue[CrawlJob]", target_host: str) -> None:
        url = job.url
        self._log(f"[*] Crawling ({job.depth}): {url}")
        try:
            with self.session.get(url, timeout=15, stream=True) as resp:
                if not (200 <= resp.status_code < 400):
                    self._log(f"[!] Non-OK status {resp.status_code} for {url}")
                    return
                content_type = resp.headers.get("Content-Type", "")
                body = _read_capped(resp)
        except requests.RequestException as e:
            self._log(f"[!] Error fetching {url}: {e}")
            return

        self._scan_body(body, url)

        if "html" not in content_type or job.depth >= self.max_depth:
            return

        soup = BeautifulSoup(body, "html.parser")
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if href:
                self._enqueue(q, urljoin(url, href), job.depth + 1, target_host)

    def _scan_body(self, body: str, page: str) -> None:
        for service, regex in RESOURCE_PATTERNS:
            for found in regex.findall(body):
                resource = found.strip()
                with self._lock:
                    if (service, resource) in self._found:
                        continue
                    self._found.add((service, resource))
                    self._matches.append(ResourceMatch(service=service, url=resource, page=page))


def _read_capped(resp) -> str:
    chunks: List[bytes] = []
    size = 0
    for chunk in resp.iter_content(65536):
        chunks.append(chunk)
        size += len(chunk)
        if size >= MAX_BODY_BYTES:
            break
    return b"".join(chunks)[:MAX_BODY_BYTES].decode(resp.encoding or "utf-8", "replace")


def format_match(m: ResourceMatch) -> str:
    return f"[{m.service}] {m.url} (found on {m.page})"


def parse_urls_from_input(url_input: Union[str, List[str]]) -> List[str]:
    """Read URLs from a list, a newline-separated string, or a path to a URL file.

    Blank lines and lines starting with '#' are dropped, a missing scheme becomes
    https://, and an unreadable file raises ValueError. Returns [] if nothing is
    usable.
    """
    if isinstance(url_input, list):
        raw_lines: List[str] = [str(item) for item in url_input]
    else:
        url_str = str(url_input).strip()
        if os.path.isfile(url_str):
            try:
                with open(url_str, "r", encoding="utf-8") as f:
                    raw_lines = f.read().splitlines()
            except OSError as e:
                raise ValueError(f"Error reading file {url_str}: {e}") from e
        else:
            raw_lines = url_str.split("\n")

    urls: List[str] = []
    for line in raw_lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        normalized = normalize_url(line)
        if normalized:
            urls.append(normalized)
    return urls


# =========================
# MCP server wiring (FastMCP)
# =========================

mcp = FastMCP("cloudscraper-standalone")


@mcp.tool()
def scan_url(
    url: Union[str, List[str]],
    depth: int = 5,
    workers: int = 2,
    no_verify: bool = False,
) -> str:
    """
    Spider URL(s) in search of cloud resources (AWS S3, Azure Blob, DigitalOcean Spaces, Google Cloud Storage).

    Supports multiple input formats:
    - Single URL: "https://example.com"
    - Multiple URLs as list: ["https://example.com", "https://test.com"]
    - File path: "/path/to/urls.txt" (one URL per line)
    - Newline-separated string: "https://example.com\\nhttps://test.com"

    Args:
        url: The starting URL(s) to crawl. Can be a single URL, list of URLs, file path, or newline-separated string.
        depth: Maximum crawl depth (default 5).
        workers: Number of concurrent worker threads per URL (default 2).
        no_verify: If True, skip TLS certificate verification.
    """
    try:
        urls = parse_urls_from_input(url)
    except ValueError as e:
        return str(e)

    if not urls:
        return "No valid URLs provided."

    scraper = CloudScraper(max_depth=depth, workers=workers, verify_tls=not no_verify)

    results: Dict[str, List[ResourceMatch]] = {}
    errors: List[str] = []
    for target in urls:
        try:
            matches = scraper.run_for_target(target)
        except Exception as e:  # one broken target must not abort the remaining ones
            errors.append(f"Error processing {target}: {e}")
            continue
        if matches:
            results[target] = matches

    total = sum(len(m) for m in results.values())
    if not total:
        return "\n".join([f"Scanned {len(urls)} URL(s). No cloud resources found."] + errors)

    lines = [f"Discovered {total} cloud resource(s) across {len(results)} of {len(urls)} URL(s) scanned:"]
    for target, matches in results.items():
        lines.append(f"\n--- Results from {target} ({len(matches)} found) ---")
        lines.extend(format_match(m) for m in matches)
    lines.extend(errors)
    return "\n".join(lines)


if __name__ == "__main__":
    # Run as a FastMCP MCP server over stdio.
    mcp.run()
