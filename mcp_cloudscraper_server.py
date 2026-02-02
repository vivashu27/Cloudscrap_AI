#!/usr/bin/env python
"""
Standalone MCP server + CloudScraper implementation.

Exposes a single MCP tool:

  - scan_url(url, depth=5, workers=2, no_verify=False)

Spider URL(s) and search for:
- AWS S3: s3.amazonaws.com
- Azure Blob: *.blob.core.windows.net
- DigitalOcean Spaces: *.digitaloceanspaces.com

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
from pathlib import Path
from typing import List, Optional, Set, Union
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from fastmcp import FastMCP


# =========================
# CloudScraper core
# =========================

AWS_RE = re.compile(r"(?i)(?:https?://)?[a-z0-9\-\.]*s3\.amazonaws\.com[^\s'\"<>]*")
AZURE_RE = re.compile(r"(?i)(?:https?://)?[a-z0-9\-\.]*\.blob\.core\.windows\.net[^\s'\"<>]*")
DO_RE = re.compile(r"(?i)(?:https?://)?[a-z0-9\-\.]*\.digitaloceanspaces\.com[^\s'\"<>]*")


@dataclass
class ResourceMatch:
    service: str
    url: str
    page: str


@dataclass
class CrawlJob:
    url: str
    depth: int


class CloudScraper:
    def __init__(
        self,
        max_depth: int = 5,
        workers: int = 2,
        verbose: bool = False,
        verify_tls: bool = True,
    ) -> None:
        self.max_depth = max_depth
        self.workers = workers
        self.verbose = verbose
        self.verify_tls = verify_tls

        self.session = requests.Session()
        self.session.verify = verify_tls
        self.session.headers.update(
            {
                "User-Agent": "cloudscraper-mcp/1.0",
            }
        )

        self._seen: Set[str] = set()
        self._seen_lock = threading.Lock()

        self._matches: List[ResourceMatch] = []
        self._matches_lock = threading.Lock()

    def log(self, msg: str) -> None:
        if self.verbose:
            sys.stderr.write(msg + "\n")

    def normalize_url(self, raw: str) -> Optional[str]:
        raw = raw.strip()
        if not raw:
            return None
        if not raw.startswith(("http://", "https://")):
            raw = "https://" + raw
        return raw

    def enqueue(self, q: "queue.Queue[CrawlJob]", url: str, depth: int, target_host: str) -> None:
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
        with self._seen_lock:
            if normalized in self._seen:
                return
            self._seen.add(normalized)
        q.put(CrawlJob(url=normalized, depth=depth))

    def crawl_worker(self, q: "queue.Queue[CrawlJob]", target_host: str) -> None:
        while True:
            try:
                job = q.get(timeout=1)
            except queue.Empty:
                return
            try:
                self.crawl_page(job, q, target_host)
            finally:
                q.task_done()

    def crawl_page(self, job: CrawlJob, q: "queue.Queue[CrawlJob]", target_host: str) -> None:
        url = job.url
        self.log(f"[*] Crawling ({job.depth}): {url}")
        try:
            resp = self.session.get(url, timeout=15)
        except requests.RequestException as e:
            self.log(f"[!] Error fetching {url}: {e}")
            return

        if not (200 <= resp.status_code < 400):
            self.log(f"[!] Non-OK status {resp.status_code} for {url}")
            return

        content_type = resp.headers.get("Content-Type", "")
        body = resp.text

        # Always scan for resources
        self.scan_for_resources(body, url)

        if "text/html" not in content_type:
            return

        if job.depth >= self.max_depth:
            return

        soup = BeautifulSoup(body, "html.parser")
        for a in soup.find_all("a", href=True):
            href = a.get("href", "").strip()
            if not href:
                continue
            next_url = urljoin(url, href)
            self.enqueue(q, next_url, job.depth + 1, target_host)

    def scan_for_resources(self, body: str, page: str) -> None:
        for name, regex in (
            ("AWS S3", AWS_RE),
            ("Azure Blob", AZURE_RE),
            ("DigitalOcean Spaces", DO_RE),
        ):
            for match in regex.findall(body):
                rm = ResourceMatch(service=name, url=match.strip(), page=page)
                with self._matches_lock:
                    self._matches.append(rm)

    def reset(self) -> None:
        """Reset the scraper state for a new scan."""
        with self._seen_lock:
            self._seen.clear()
        with self._matches_lock:
            self._matches.clear()

    def run_for_target(self, start_url: str) -> List[ResourceMatch]:
        normalized = self.normalize_url(start_url)
        if not normalized:
            return []
        parsed = urlparse(normalized)
        target_host = parsed.netloc

        q: "queue.Queue[CrawlJob]" = queue.Queue()
        self.enqueue(q, normalized, 0, target_host)

        threads: List[threading.Thread] = []
        for _ in range(self.workers):
            t = threading.Thread(target=self.crawl_worker, args=(q, target_host), daemon=True)
            t.start()
            threads.append(t)

        q.join()
        return list(self._matches)


def format_match(m: ResourceMatch) -> str:
    return f"[{m.service}] {m.url} (found on {m.page})"


def parse_urls_from_input(url_input: Union[str, List[str]]) -> List[str]:
    """
    Parse URLs from various input formats:
    - Single URL string
    - List of URLs
    - File path (reads URLs from file, one per line)
    - Newline-separated string of URLs
    """
    urls: List[str] = []
    
    # If it's a list, use it directly
    if isinstance(url_input, list):
        urls.extend(url_input)
    else:
        # Check if it's a file path
        url_str = str(url_input).strip()
        if os.path.exists(url_str) and os.path.isfile(url_str):
            try:
                with open(url_str, 'r', encoding='utf-8') as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith('#'):
                            urls.append(line)
            except Exception as e:
                raise ValueError(f"Error reading file {url_str}: {e}")
        else:
            # Treat as URL(s) - could be single URL or newline-separated
            for line in url_str.split('\n'):
                line = line.strip()
                if line and not line.startswith('#'):
                    urls.append(line)
    
    # Normalize and filter empty URLs
    normalized_urls: List[str] = []
    for url in urls:
        url = url.strip()
        if url:
            # Add protocol if missing
            if not url.startswith(("http://", "https://")):
                url = "https://" + url
            normalized_urls.append(url)
    
    return normalized_urls


# =========================
# MCP server wiring (FastMCP)
# =========================

mcp = FastMCP("cloudscraper-standalone")


@mcp.tool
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
        # Parse URLs from various input formats
        urls = parse_urls_from_input(url)
        
        if not urls:
            return "No valid URLs provided."
        
        # Create scraper instance
        scraper = CloudScraper(
            max_depth=depth,
            workers=max(workers, 1),
            verbose=False,
            verify_tls=not no_verify,
        )
        
        all_matches: List[ResourceMatch] = []
        results_by_url: dict[str, List[ResourceMatch]] = {}
        
        # Process each URL
        for url_item in urls:
            scraper.reset()  # Reset state for each URL
            try:
                matches = scraper.run_for_target(url_item)
                if matches:
                    results_by_url[url_item] = matches
                    all_matches.extend(matches)
            except Exception as e:
                # Continue with other URLs even if one fails
                results_by_url[url_item] = []
                error_msg = f"Error processing {url_item}: {str(e)}"
                sys.stderr.write(error_msg + "\n")
        
        if not all_matches:
            summary = f"Scanned {len(urls)} URL(s). No cloud resources found."
            return summary
        
        # Format results
        lines = [f"Discovered {len(all_matches)} cloud resource(s) from {len(urls)} URL(s):\n"]
        
        # Group by URL for better readability
        for url_item, matches in results_by_url.items():
            if matches:
                lines.append(f"\n--- Results from {url_item} ({len(matches)} found) ---")
                for m in matches:
                    lines.append(format_match(m))
        
        # Also provide a summary
        lines.append(f"\n\nSummary: {len(all_matches)} total resource(s) found across {len([u for u, m in results_by_url.items() if m])} URL(s).")
        
        return "\n".join(lines)
    
    except Exception as e:
        error_msg = f"Error during scan: {str(e)}"
        sys.stderr.write(error_msg + "\n")
        return error_msg

if __name__ == "__main__":
    # Run as a FastMCP MCP server over stdio.
    mcp.run()