"""Sinhronizuje dokumente iz CouchDB u Elasticsearch."""

import argparse
import json
import sys
import time
from collections.abc import Iterator

import requests

from config import (
    COUCHDB_URL,
    DB_NAME,
    ES_BULK_BATCH_SIZE,
    ES_BULK_RETRIES,
    ES_BULK_RETRY_DELAY_SEC,
    ES_INDEX,
    ES_URL,
)


def iter_all_documents(page_size: int = 500) -> Iterator[dict]:
    params: dict[str, str | int] = {"include_docs": "true", "limit": page_size}
    url = f"{COUCHDB_URL}/{DB_NAME}/_all_docs"

    while True:
        response = requests.get(url, params=params, timeout=120)
        response.raise_for_status()
        payload = response.json()
        rows = payload.get("rows", [])

        for row in rows:
            doc = row.get("doc")
            if doc and not doc.get("_id", "").startswith("_design"):
                yield doc

        if len(rows) < page_size:
            break

        params["startkey"] = json.dumps(rows[-1]["id"])
        params["skip"] = 1


def _build_bulk_body(documents: list[dict]) -> bytes:
    lines: list[str] = []
    for doc in documents:
        doc_id = doc["_id"]
        source = {key: value for key, value in doc.items() if not key.startswith("_")}
        lines.append(json.dumps({"index": {"_index": ES_INDEX, "_id": doc_id}}))
        lines.append(json.dumps(source))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _post_bulk(body: bytes) -> None:
    for attempt in range(ES_BULK_RETRIES):
        response = requests.post(
            f"{ES_URL}/_bulk",
            data=body,
            headers={"Content-Type": "application/x-ndjson"},
            timeout=300,
        )

        if response.status_code == 429:
            wait = ES_BULK_RETRY_DELAY_SEC * (2**attempt)
            print(f"  ES rate limit (429), cekam {wait}s...", flush=True)
            time.sleep(wait)
            continue

        response.raise_for_status()
        result = response.json()
        if result.get("errors"):
            first_error = next(
                item["index"]["error"]
                for item in result["items"]
                if "error" in item.get("index", {})
            )
            raise RuntimeError(f"Elasticsearch bulk greska: {first_error}")
        return

    raise RuntimeError(
        f"Elasticsearch bulk nije uspio nakon {ES_BULK_RETRIES} pokusaja (429 Too Many Requests)."
    )


def bulk_index(documents: list[dict]) -> None:
    if not documents:
        return

    for batch_start in range(0, len(documents), ES_BULK_BATCH_SIZE):
        batch = documents[batch_start : batch_start + ES_BULK_BATCH_SIZE]
        _post_bulk(_build_bulk_body(batch))


def sync_documents(refresh: bool = True, show_progress: bool = True) -> float:
    started = time.perf_counter()
    batch: list[dict] = []
    total = 0

    for doc in iter_all_documents():
        batch.append(doc)
        if len(batch) >= ES_BULK_BATCH_SIZE:
            _post_bulk(_build_bulk_body(batch))
            total += len(batch)
            if show_progress and total % 5000 == 0:
                print(f"  ... {total} dokumenata", flush=True)
            batch = []

    if batch:
        _post_bulk(_build_bulk_body(batch))
        total += len(batch)

    if refresh:
        requests.post(f"{ES_URL}/{ES_INDEX}/_refresh", timeout=120).raise_for_status()

    elapsed = time.perf_counter() - started
    print(f"Sinhronizovano {total} dokumenata u Elasticsearch za {elapsed:.2f}s")
    return elapsed


def main() -> int:
    parser = argparse.ArgumentParser(description="Sinhronizuj CouchDB dokumente u Elasticsearch.")
    parser.add_argument(
        "--no-refresh",
        action="store_true",
        help="Preskoci ES _refresh nakon bulk indexiranja.",
    )
    args = parser.parse_args()

    try:
        sync_documents(refresh=not args.no_refresh)
    except (requests.RequestException, RuntimeError) as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
