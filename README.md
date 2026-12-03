# Cloudscrap_AI

An MCP server that spiders a site and reports the cloud-storage URLs embedded in
its pages: AWS S3 (including regional endpoints), Azure Blob, DigitalOcean
Spaces and Google Cloud Storage.

## Setup

```sh
pip install -r requirements.txt
python3 mcp_cloudscraper_server.py   # serves MCP over stdio
```

Register it with an MCP client by pointing the client at that command.

## The tool

`scan_url(url, depth=5, workers=2, no_verify=False) -> str`

- `url` — a single URL, a list of URLs, a newline-separated string, or a path to
  a file with one URL per line (`#` comments and blank lines are ignored). A
  missing scheme becomes `https://`.
- `depth` — maximum link depth from each starting URL.
- `workers` — crawl threads per target.
- `no_verify` — skip TLS certificate verification.

Returns a human-readable report grouped by starting URL. Each distinct resource
is listed once per target, with the first page it was seen on. Targets that fail
are reported in the output rather than aborting the scan.

Crawling stays on the starting URL's host and stops at `MAX_PAGES` pages per
target; only the first `MAX_BODY_BYTES` of each response is scanned. Both are
module-level constants in `mcp_cloudscraper_server.py`.

## Tests

```sh
python3 test_mcp_cloudscraper_server.py   # or: pytest
```

No network access required.
