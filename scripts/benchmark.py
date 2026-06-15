"""Benchmark: isti set upita u scenariju A (samo CouchDB) i B (CouchDB + Elasticsearch)."""

import argparse
import csv
import json
import random
import statistics
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable

import requests

from config import (
    BENCHMARK_ITERATIONS,
    COUCHDB_URL,
    DB_NAME,
    ES_INDEX,
    ES_URL,
    INSERT_BATCH_SIZE,
    SAMPLE_DOC_INDEX,
    SEARCH_BRAND,
    SEARCH_CATEGORY,
    SEARCH_TEXT,
    SINGLE_INSERT_OFFSET,
)
from seed_data import generate_product
from sync_to_es import bulk_index, sync_documents
from warmup_views import warmup_all_views

ScenarioFn = Callable[[], None]

FIND_RETRIES = 5
FIND_RETRY_DELAY_SEC = 2


def resolve_mango_index(field_names: list[str]) -> list[str] | None:
    response = requests.get(f"{COUCHDB_URL}/{DB_NAME}/_index", timeout=60)
    response.raise_for_status()
    for index in response.json().get("indexes", []):
        if index.get("type") != "json":
            continue
        fields = [next(iter(field.keys())) for field in index["def"]["fields"]]
        if fields == field_names:
            return [index["ddoc"], index["name"]]
    return None


def couchdb_find(payload: dict, timeout: int = 120) -> None:
    url = f"{COUCHDB_URL}/{DB_NAME}/_find"
    last_error: Exception | None = None
    for attempt in range(FIND_RETRIES):
        try:
            response = requests.post(url, json=payload, timeout=timeout)
            if response.status_code in (500, 502, 503) and attempt + 1 < FIND_RETRIES:
                time.sleep(FIND_RETRY_DELAY_SEC)
                continue
            response.raise_for_status()
            return
        except requests.RequestException as exc:
            last_error = exc
            if attempt + 1 < FIND_RETRIES:
                time.sleep(FIND_RETRY_DELAY_SEC)
                continue
            raise
    if last_error:
        raise last_error


@dataclass(frozen=True)
class BenchmarkTest:
    test_id: str
    name: str
    query_type: str
    hypothesis: str
    description: str
    couchdb_fn: ScenarioFn
    combo_fn: ScenarioFn


def resolve_sample_doc_id() -> str:
    padded = f"{SAMPLE_DOC_INDEX:06d}"
    for candidate in (f"product_{padded}", f"product_{SAMPLE_DOC_INDEX:05d}"):
        response = requests.head(f"{COUCHDB_URL}/{DB_NAME}/{candidate}", timeout=30)
        if response.status_code == 200:
            return candidate
    raise RuntimeError("Sample dokument nije pronadjen. Pokreni seed prije benchmark-a.")


def measure(fn: ScenarioFn, iterations: int) -> dict:
    samples: list[float] = []
    for _ in range(iterations):
        started = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - started) * 1000)

    return {
        "iterations": iterations,
        "avg_ms": round(statistics.mean(samples), 2),
        "min_ms": round(min(samples), 2),
        "max_ms": round(max(samples), 2),
    }


def make_test_suite(sample_doc_id: str, insert_base: int) -> list[BenchmarkTest]:
    compound_index = resolve_mango_index(["category", "in_stock", "price"])

    def couchdb_get_by_id() -> None:
        response = requests.get(f"{COUCHDB_URL}/{DB_NAME}/{sample_doc_id}", timeout=30)
        response.raise_for_status()

    def couchdb_filter_category() -> None:
        payload = {"selector": {"category": SEARCH_CATEGORY}, "limit": 100}
        couchdb_find(payload, timeout=120)

    def couchdb_filter_price_range() -> None:
        payload = {
            "selector": {"price": {"$gte": 20, "$lte": 100}},
            "limit": 100,
        }
        couchdb_find(payload, timeout=120)

    def couchdb_full_text_search() -> None:
        payload = {
            "selector": {
                "$and": [
                    {"category": SEARCH_CATEGORY},
                    {
                        "description": {
                            "$regex": "(?i).*(premium|reliable|performance).*"
                        }
                    },
                ]
            },
            "limit": 100,
        }
        couchdb_find(payload, timeout=300)

    def couchdb_aggregation_by_category() -> None:
        response = requests.get(
            f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/price_by_category",
            params={"group": "true"},
            timeout=300,
        )
        response.raise_for_status()

    def elasticsearch_full_text_search() -> None:
        payload = {
            "query": {
                "bool": {
                    "must": [{"match": {"description": SEARCH_TEXT}}],
                    "filter": [{"term": {"category": SEARCH_CATEGORY}}],
                }
            },
            "size": 100,
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def elasticsearch_aggregation_by_category() -> None:
        payload = {
            "size": 0,
            "aggs": {
                "by_category": {
                    "terms": {"field": "category"},
                    "aggs": {
                        "avg_price": {"avg": {"field": "price"}},
                        "max_price": {"max": {"field": "price"}},
                    },
                }
            },
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def couchdb_insert_only() -> None:
        docs = [
            generate_product(insert_base + i, random.Random(insert_base + i))
            for i in range(INSERT_BATCH_SIZE)
        ]
        response = requests.post(
            f"{COUCHDB_URL}/{DB_NAME}/_bulk_docs",
            json={"docs": docs},
            timeout=120,
        )
        response.raise_for_status()

    def couchdb_insert_with_sync() -> None:
        docs = [
            generate_product(insert_base + INSERT_BATCH_SIZE + i, random.Random(insert_base + i))
            for i in range(INSERT_BATCH_SIZE)
        ]
        response = requests.post(
            f"{COUCHDB_URL}/{DB_NAME}/_bulk_docs",
            json={"docs": docs},
            timeout=120,
        )
        response.raise_for_status()
        bulk_index(docs)
        requests.post(f"{ES_URL}/{ES_INDEX}/_refresh", timeout=60).raise_for_status()

    def couchdb_update_document() -> None:
        response = requests.get(f"{COUCHDB_URL}/{DB_NAME}/{sample_doc_id}", timeout=30)
        response.raise_for_status()
        doc = response.json()
        doc["price"] = round(doc.get("price", 50) + 0.01, 2)
        response = requests.put(
            f"{COUCHDB_URL}/{DB_NAME}/{sample_doc_id}",
            json=doc,
            timeout=30,
        )
        response.raise_for_status()

    def couchdb_update_with_sync() -> None:
        response = requests.get(f"{COUCHDB_URL}/{DB_NAME}/{sample_doc_id}", timeout=30)
        response.raise_for_status()
        doc = response.json()
        doc["price"] = round(doc.get("price", 50) + 0.01, 2)
        response = requests.put(
            f"{COUCHDB_URL}/{DB_NAME}/{sample_doc_id}",
            json=doc,
            timeout=30,
        )
        response.raise_for_status()
        source = {key: value for key, value in doc.items() if not key.startswith("_")}
        requests.put(
            f"{ES_URL}/{ES_INDEX}/_doc/{sample_doc_id}",
            json=source,
            timeout=30,
        ).raise_for_status()

    def couchdb_compound_filter() -> None:
        payload = {
            "selector": {
                "$and": [
                    {"category": SEARCH_CATEGORY},
                    {"in_stock": True},
                    {"price": {"$gte": 50, "$lte": 200}},
                ]
            },
            "limit": 100,
        }
        if compound_index:
            payload["use_index"] = compound_index
        couchdb_find(payload, timeout=120)

    def couchdb_sort_by_price() -> None:
        response = requests.get(
            f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/by_category_price",
            params={
                "descending": "true",
                "startkey": json.dumps([SEARCH_CATEGORY, {}]),
                "endkey": json.dumps([SEARCH_CATEGORY]),
                "limit": 50,
            },
            timeout=120,
        )
        response.raise_for_status()

    def couchdb_multi_criteria_search() -> None:
        payload = {
            "selector": {
                "$and": [
                    {"brand": SEARCH_BRAND},
                    {"category": SEARCH_CATEGORY},
                    {"name": {"$regex": "(?i).*premium.*"}},
                ]
            },
            "limit": 100,
        }
        couchdb_find(payload, timeout=300)

    def elasticsearch_multi_criteria_search() -> None:
        payload = {
            "query": {
                "bool": {
                    "must": [{"match": {"name": "premium"}}],
                    "filter": [
                        {"term": {"brand": SEARCH_BRAND}},
                        {"term": {"category": SEARCH_CATEGORY}},
                    ],
                }
            },
            "size": 100,
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def couchdb_top_rated_in_category() -> None:
        response = requests.get(
            f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/by_category_rating",
            params={
                "descending": "true",
                "startkey": json.dumps([SEARCH_CATEGORY, {}]),
                "endkey": json.dumps([SEARCH_CATEGORY]),
                "limit": 20,
            },
            timeout=120,
        )
        response.raise_for_status()

    def elasticsearch_top_rated_in_category() -> None:
        payload = {
            "query": {"term": {"category": SEARCH_CATEGORY}},
            "sort": [{"rating": "desc"}],
            "size": 20,
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def couchdb_count_by_brand() -> None:
        response = requests.get(
            f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/count_by_brand",
            params={"group": "true"},
            timeout=300,
        )
        response.raise_for_status()

    def elasticsearch_count_by_brand() -> None:
        payload = {
            "size": 0,
            "aggs": {"by_brand": {"terms": {"field": "brand", "size": 20}}},
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def couchdb_price_histogram() -> None:
        response = requests.get(
            f"{COUCHDB_URL}/{DB_NAME}/_design/benchmark/_view/price_histogram",
            params={"group": "true"},
            timeout=300,
        )
        response.raise_for_status()

    def elasticsearch_price_histogram() -> None:
        payload = {
            "size": 0,
            "aggs": {"price_buckets": {"histogram": {"field": "price", "interval": 50}}},
        }
        response = requests.post(f"{ES_URL}/{ES_INDEX}/_search", json=payload, timeout=120)
        response.raise_for_status()

    def couchdb_single_insert() -> None:
        doc_id = insert_base + SINGLE_INSERT_OFFSET + int(time.time() * 1000) % 1_000_000
        doc = generate_product(doc_id, random.Random(doc_id))
        response = requests.post(f"{COUCHDB_URL}/{DB_NAME}", json=doc, timeout=30)
        response.raise_for_status()

    def couchdb_single_insert_with_sync() -> None:
        doc_id = insert_base + SINGLE_INSERT_OFFSET + 1_000_000 + int(time.time() * 1000) % 1_000_000
        doc = generate_product(doc_id, random.Random(doc_id))
        response = requests.post(f"{COUCHDB_URL}/{DB_NAME}", json=doc, timeout=30)
        response.raise_for_status()
        source = {key: value for key, value in doc.items() if not key.startswith("_")}
        requests.put(
            f"{ES_URL}/{ES_INDEX}/_doc/{doc['_id']}",
            json=source,
            timeout=30,
        ).raise_for_status()

    return [
        BenchmarkTest(
            test_id="T1",
            name="get_by_id",
            query_type="simple",
            hypothesis="H1",
            description="Dohvat jednog dokumenta po ID (CRUD)",
            couchdb_fn=couchdb_get_by_id,
            combo_fn=couchdb_get_by_id,
        ),
        BenchmarkTest(
            test_id="T2",
            name="filter_category",
            query_type="simple",
            hypothesis="H1",
            description=f"Jednostavan filter: category={SEARCH_CATEGORY}",
            couchdb_fn=couchdb_filter_category,
            combo_fn=couchdb_filter_category,
        ),
        BenchmarkTest(
            test_id="T3",
            name="filter_price_range",
            query_type="simple",
            hypothesis="H1",
            description="Jednostavan filter: price izmedju 20 i 100",
            couchdb_fn=couchdb_filter_price_range,
            combo_fn=couchdb_filter_price_range,
        ),
        BenchmarkTest(
            test_id="T4",
            name="full_text_search",
            query_type="complex",
            hypothesis="H0",
            description=f"Kompleksna pretraga teksta + filter category={SEARCH_CATEGORY}",
            couchdb_fn=couchdb_full_text_search,
            combo_fn=elasticsearch_full_text_search,
        ),
        BenchmarkTest(
            test_id="T5",
            name="aggregation_by_category",
            query_type="complex",
            hypothesis="H0",
            description="Agregacija: prosjek i max cijene po kategoriji",
            couchdb_fn=couchdb_aggregation_by_category,
            combo_fn=elasticsearch_aggregation_by_category,
        ),
        BenchmarkTest(
            test_id="T6",
            name="bulk_insert",
            query_type="write",
            hypothesis="H2",
            description=f"Bulk insert {INSERT_BATCH_SIZE} dokumenata",
            couchdb_fn=couchdb_insert_only,
            combo_fn=couchdb_insert_with_sync,
        ),
        BenchmarkTest(
            test_id="T7",
            name="update_document",
            query_type="simple",
            hypothesis="H1",
            description="Azuriranje jednog dokumenta (CRUD update)",
            couchdb_fn=couchdb_update_document,
            combo_fn=couchdb_update_document,
        ),
        BenchmarkTest(
            test_id="T8",
            name="compound_filter",
            query_type="simple",
            hypothesis="H1",
            description="Vise polja: category + in_stock + raspon cijene",
            couchdb_fn=couchdb_compound_filter,
            combo_fn=couchdb_compound_filter,
        ),
        BenchmarkTest(
            test_id="T9",
            name="sort_by_price",
            query_type="simple",
            hypothesis="H1",
            description=f"Sortiranje po cijeni (desc) unutar kategorije {SEARCH_CATEGORY}",
            couchdb_fn=couchdb_sort_by_price,
            combo_fn=couchdb_sort_by_price,
        ),
        BenchmarkTest(
            test_id="T10",
            name="multi_criteria_search",
            query_type="complex",
            hypothesis="H0",
            description=f"Brand + kategorija + tekst u nazivu ({SEARCH_BRAND})",
            couchdb_fn=couchdb_multi_criteria_search,
            combo_fn=elasticsearch_multi_criteria_search,
        ),
        BenchmarkTest(
            test_id="T11",
            name="top_rated_in_category",
            query_type="complex",
            hypothesis="H0",
            description=f"Top 20 po ratingu u kategoriji {SEARCH_CATEGORY}",
            couchdb_fn=couchdb_top_rated_in_category,
            combo_fn=elasticsearch_top_rated_in_category,
        ),
        BenchmarkTest(
            test_id="T12",
            name="count_by_brand",
            query_type="complex",
            hypothesis="H0",
            description="Broj dokumenata po brendu (agregacija)",
            couchdb_fn=couchdb_count_by_brand,
            combo_fn=elasticsearch_count_by_brand,
        ),
        BenchmarkTest(
            test_id="T13",
            name="price_histogram",
            query_type="complex",
            hypothesis="H0",
            description="Histogram cijena (bucket interval 50)",
            couchdb_fn=couchdb_price_histogram,
            combo_fn=elasticsearch_price_histogram,
        ),
        BenchmarkTest(
            test_id="T14",
            name="single_insert",
            query_type="write",
            hypothesis="H2",
            description="Insert jednog dokumenta",
            couchdb_fn=couchdb_single_insert,
            combo_fn=couchdb_single_insert_with_sync,
        ),
        BenchmarkTest(
            test_id="T15",
            name="update_with_sync",
            query_type="write",
            hypothesis="H2",
            description="Azuriranje dokumenta + sinhronizacija u ES",
            couchdb_fn=couchdb_update_document,
            combo_fn=couchdb_update_with_sync,
        ),
    ]


def get_doc_count() -> int:
    response = requests.get(f"{COUCHDB_URL}/{DB_NAME}", timeout=30)
    response.raise_for_status()
    return response.json().get("doc_count", 0)


def run_benchmarks(iterations: int, doc_count: int) -> list[dict]:
    sample_doc_id = resolve_sample_doc_id()
    insert_base = 200_000 + (int(time.time()) % 500_000)
    tests = make_test_suite(sample_doc_id, insert_base)
    results: list[dict] = []

    scenarios = (
        ("A_couchdb_only", lambda test: test.couchdb_fn),
        ("B_couchdb_elasticsearch", lambda test: test.combo_fn),
    )

    for scenario, fn_resolver in scenarios:
        print(f"\nScenarij: {scenario}")
        for test in tests:
            fn = fn_resolver(test)
            if test.query_type == "simple":
                backend = "couchdb"
            elif test.query_type == "complex" and scenario == "B_couchdb_elasticsearch":
                backend = "elasticsearch"
            elif test.query_type == "complex":
                backend = "couchdb"
            elif test.query_type == "write" and scenario == "B_couchdb_elasticsearch":
                backend = "couchdb+elasticsearch"
            else:
                backend = "couchdb"

            label = f"{test.test_id}_{test.name}"
            print(f"  {label} [{backend}]...", end=" ", flush=True)
            metrics = measure(fn, iterations)
            row = {
                "scenario": scenario,
                "test_id": test.test_id,
                "test_name": test.name,
                "query_type": test.query_type,
                "hypothesis": test.hypothesis,
                "description": test.description,
                "backend": backend,
                "doc_count": doc_count,
                **metrics,
            }
            results.append(row)
            print(f"{row['avg_ms']} ms (avg)")

    print("\n--- Poredjenje istih testova (A vs B) ---")
    for test in tests:
        a = next(r for r in results if r["test_id"] == test.test_id and r["scenario"] == "A_couchdb_only")
        b = next(r for r in results if r["test_id"] == test.test_id and r["scenario"] == "B_couchdb_elasticsearch")
        diff = round(b["avg_ms"] - a["avg_ms"], 2)
        winner = "A" if a["avg_ms"] < b["avg_ms"] else "B" if b["avg_ms"] < a["avg_ms"] else "="
        print(
            f"  {test.test_id} ({test.query_type}, {test.hypothesis}): "
            f"A={a['avg_ms']} ms, B={b['avg_ms']} ms, razlika={diff:+.2f} ms, brzi={winner}"
        )

    return results


RAW_FIELDNAMES = [
    "timestamp",
    "scenario",
    "test_id",
    "test_name",
    "query_type",
    "hypothesis",
    "description",
    "backend",
    "doc_count",
    "iterations",
    "avg_ms",
    "min_ms",
    "max_ms",
]

COMPARISON_FIELDNAMES = [
    "timestamp",
    "test_id",
    "test_name",
    "hypothesis",
    "query_type",
    "description",
    "doc_count",
    "iterations",
    "backend_a",
    "backend_b",
    "avg_ms_a",
    "avg_ms_b",
    "avg_diff_ms",
    "avg_diff_pct",
    "min_ms_a",
    "min_ms_b",
    "min_diff_ms",
    "max_ms_a",
    "max_ms_b",
    "max_diff_ms",
    "faster_scenario",
]


def _pct_diff(base: float, diff: float) -> float | None:
    if base == 0:
        return None
    return round((diff / base) * 100, 2)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def build_comparison_rows(rows: list[dict], timestamp: str) -> list[dict]:
    by_test: dict[str, dict[str, dict]] = {}
    for row in rows:
        by_test.setdefault(row["test_id"], {})[row["scenario"]] = row

    comparison: list[dict] = []
    for test_id in sorted(by_test):
        scenarios = by_test[test_id]
        a = scenarios["A_couchdb_only"]
        b = scenarios["B_couchdb_elasticsearch"]
        avg_diff = round(b["avg_ms"] - a["avg_ms"], 2)
        min_diff = round(b["min_ms"] - a["min_ms"], 2)
        max_diff = round(b["max_ms"] - a["max_ms"], 2)
        if a["avg_ms"] < b["avg_ms"]:
            faster = "A"
        elif b["avg_ms"] < a["avg_ms"]:
            faster = "B"
        else:
            faster = "="

        comparison.append(
            {
                "timestamp": timestamp,
                "test_id": test_id,
                "test_name": a["test_name"],
                "hypothesis": a["hypothesis"],
                "query_type": a["query_type"],
                "description": a["description"],
                "doc_count": a["doc_count"],
                "iterations": a["iterations"],
                "backend_a": a["backend"],
                "backend_b": b["backend"],
                "avg_ms_a": a["avg_ms"],
                "avg_ms_b": b["avg_ms"],
                "avg_diff_ms": avg_diff,
                "avg_diff_pct": _pct_diff(a["avg_ms"], avg_diff),
                "min_ms_a": a["min_ms"],
                "min_ms_b": b["min_ms"],
                "min_diff_ms": min_diff,
                "max_ms_a": a["max_ms"],
                "max_ms_b": b["max_ms"],
                "max_diff_ms": max_diff,
                "faster_scenario": faster,
            }
        )
    return comparison


def save_results(rows: list[dict], output_path: Path) -> list[Path]:
    timestamp = datetime.now().isoformat(timespec="seconds")
    stamped_rows = [{"timestamp": timestamp, **row} for row in rows]

    output_path = output_path.resolve()
    stem = output_path.stem
    parent = output_path.parent
    saved: list[Path] = []

    _write_csv(output_path, RAW_FIELDNAMES, stamped_rows)
    saved.append(output_path)

    for hypothesis in ("H0", "H1", "H2"):
        filtered = [row for row in stamped_rows if row["hypothesis"] == hypothesis]
        path = parent / f"{stem}_{hypothesis}.csv"
        _write_csv(path, RAW_FIELDNAMES, filtered)
        saved.append(path)

    comparison_rows = build_comparison_rows(rows, timestamp)
    comparison_path = parent / f"{stem}_comparison.csv"
    _write_csv(comparison_path, COMPARISON_FIELDNAMES, comparison_rows)
    saved.append(comparison_path)

    for hypothesis in ("H0", "H1", "H2"):
        filtered = [row for row in comparison_rows if row["hypothesis"] == hypothesis]
        path = parent / f"{stem}_comparison_{hypothesis}.csv"
        _write_csv(path, COMPARISON_FIELDNAMES, filtered)
        saved.append(path)

    return saved


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Isti set upita u scenariju A (CouchDB) i B (CouchDB+ES)."
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=BENCHMARK_ITERATIONS,
        help=f"Broj ponavljanja po testu (default: {BENCHMARK_ITERATIONS}).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("../results/benchmark_latest.csv"),
        help="Putanja do CSV izlaza.",
    )
    parser.add_argument(
        "--skip-sync",
        action="store_true",
        help="Preskoci sinhronizaciju prije scenarija B.",
    )
    args = parser.parse_args()

    doc_count = get_doc_count()
    if doc_count == 0:
        print("Baza je prazna. Pokreni seed_data.py prije benchmark-a.", file=sys.stderr)
        return 1

    try:
        if not args.skip_sync:
            print("Sinhronizacija CouchDB -> Elasticsearch (priprema scenarija B)...")
            sync_documents()

        warmup_all_views(doc_count)

        rows = run_benchmarks(args.iterations, doc_count)
        saved_paths = save_results(rows, args.output.resolve())
        print("\nRezultati sacuvani u:")
        for path in saved_paths:
            print(f"  {path}")
    except (requests.RequestException, RuntimeError) as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
