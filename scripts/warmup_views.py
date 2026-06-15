"""Gradi CouchDB view-ove prije benchmarka (nakon seed-a na velikim bazama)."""

import sys
import time

import requests

from config import (
    COUCHDB_URL,
    DB_NAME,
    VIEW_WARMUP_BASE_TIMEOUT_SEC,
    VIEW_WARMUP_EXTRA_PER_100K_SEC,
    VIEW_WARMUP_REQUEST_TIMEOUT_SEC,
)

COUCHDB_VIEWS = [
    ("price_by_category", {"group": "true"}),
    ("count_by_brand", {"group": "true"}),
    ("price_histogram", {"group": "true"}),
    ("by_category_price", {"limit": 1}),
    ("by_category_rating", {"limit": 1}),
]


def compute_warmup_timeout(doc_count: int) -> int:
    blocks = max(doc_count, 0) // 100_000
    return VIEW_WARMUP_BASE_TIMEOUT_SEC + blocks * VIEW_WARMUP_EXTRA_PER_100K_SEC


def wait_for_view(view_name: str, params: dict, timeout_sec: int) -> float:
    url = f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/{view_name}"
    deadline = time.time() + timeout_sec
    started = time.perf_counter()
    last_status = "cekanje"

    while time.time() < deadline:
        try:
            response = requests.get(
                url,
                params=params,
                timeout=VIEW_WARMUP_REQUEST_TIMEOUT_SEC,
            )
        except requests.RequestException as exc:
            last_status = f"greska: {exc}"
            time.sleep(3)
            continue

        if response.status_code == 200:
            elapsed = time.perf_counter() - started
            print(f"    OK za {elapsed:.1f}s")
            return elapsed

        if response.status_code == 404:
            last_status = "view ne postoji (pokreni setup_environment.py nakon seed-a)"
        elif response.status_code == 500:
            last_status = "view se jos gradi (500)"
        else:
            response.raise_for_status()

        elapsed = int(time.perf_counter() - started)
        print(f"    ... {elapsed}s ({last_status})", flush=True)
        time.sleep(3)

    raise RuntimeError(
        f"CouchDB view '{view_name}' nije spreman nakon {timeout_sec}s ({last_status})"
    )


def warmup_all_views(doc_count: int) -> float:
    timeout = compute_warmup_timeout(doc_count)
    print(
        f"Gradim CouchDB view-ove za {doc_count} dokumenata "
        f"(timeout {timeout // 60} min)..."
    )

    total_started = time.perf_counter()
    for view_name, params in COUCHDB_VIEWS:
        print(f"  {view_name}...", flush=True)
        wait_for_view(view_name, params, timeout)

    total = time.perf_counter() - total_started
    print(f"CouchDB view-ovi spremni za {total:.1f}s")
    return total


def main() -> int:
    from benchmark import get_doc_count

    try:
        doc_count = get_doc_count()
        if doc_count == 0:
            print("Baza je prazna.", file=sys.stderr)
            return 1
        warmup_all_views(doc_count)
    except (requests.RequestException, RuntimeError) as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
