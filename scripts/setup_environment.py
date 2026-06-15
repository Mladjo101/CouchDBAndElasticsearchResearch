"""Kreira CouchDB bazu, Mango indeks i Elasticsearch mapping."""

import argparse
import sys

import requests

from config import COUCHDB_URL, DB_NAME, ES_INDEX, ES_URL


def setup_couchdb() -> None:
    base = f"{COUCHDB_URL}/{DB_NAME}"
    response = requests.put(base, timeout=30)
    if response.status_code not in (200, 201, 412):
        response.raise_for_status()
    print(f"CouchDB baza '{DB_NAME}': OK")

    mango_indexes = [
        ["category", "brand", "price", "rating", "in_stock", "name", "description"],
        ["category", "in_stock", "price"],
        ["brand", "category", "name"],
    ]
    for fields in mango_indexes:
        response = requests.post(f"{base}/_index", json={"index": {"fields": fields}}, timeout=30)
        if response.status_code not in (200, 201):
            response.raise_for_status()
    print("CouchDB Mango indeksi: OK")

    design_doc = {
        "_id": "_design/benchmark",
        "views": {
            "price_by_category": {
                "map": (
                    "function(doc) {"
                    "  if (doc.category && doc.price != null) {"
                    "    emit(doc.category, doc.price);"
                    "  }"
                    "}"
                ),
                "reduce": "_stats",
            },
            "count_by_brand": {
                "map": "function(doc) { if (doc.brand) { emit(doc.brand, 1); } }",
                "reduce": "_count",
            },
            "price_histogram": {
                "map": (
                    "function(doc) {"
                    "  if (doc.price != null) {"
                    "    var bucket = Math.floor(doc.price / 50) * 50;"
                    "    emit(bucket, 1);"
                    "  }"
                    "}"
                ),
                "reduce": "_count",
            },
            "by_category_price": {
                "map": (
                    "function(doc) {"
                    "  if (doc.category && doc.price != null) {"
                    "    emit([doc.category, doc.price], null);"
                    "  }"
                    "}"
                ),
            },
            "by_category_rating": {
                "map": (
                    "function(doc) {"
                    "  if (doc.category && doc.rating != null) {"
                    "    emit([doc.category, doc.rating], null);"
                    "  }"
                    "}"
                ),
            },
        },
    }
    design_url = f"{base}/_design/benchmark"
    existing = requests.get(design_url, timeout=30)
    if existing.status_code == 200:
        current = existing.json()
        if current.get("views") == design_doc["views"]:
            print("CouchDB view za agregaciju: vec postoji, preskoceno")
        else:
            design_doc["_rev"] = current["_rev"]
            response = requests.put(design_url, json=design_doc, timeout=30)
            response.raise_for_status()
            print("CouchDB view za agregaciju: azuriran")
    elif existing.status_code == 404:
        response = requests.put(design_url, json=design_doc, timeout=30)
        response.raise_for_status()
        print("CouchDB view za agregaciju: OK")
    else:
        existing.raise_for_status()


def setup_elasticsearch(recreate: bool = False) -> None:
    index_url = f"{ES_URL}/{ES_INDEX}"
    exists = requests.head(index_url, timeout=30).status_code == 200

    if recreate and exists:
        requests.delete(index_url, timeout=30)
        exists = False

    if exists:
        print(f"Elasticsearch indeks '{ES_INDEX}': vec postoji, preskoceno")
        return

    mapping = {
        "mappings": {
            "properties": {
                "name": {"type": "text"},
                "description": {"type": "text"},
                "category": {"type": "keyword"},
                "brand": {"type": "keyword"},
                "price": {"type": "float"},
                "rating": {"type": "float"},
                "in_stock": {"type": "boolean"},
                "tags": {"type": "keyword"},
                "created_at": {"type": "date"},
            }
        }
    }

    response = requests.put(index_url, json=mapping, timeout=30)
    if response.status_code not in (200, 201):
        response.raise_for_status()
    print(f"Elasticsearch indeks '{ES_INDEX}': OK")


def main() -> int:
    parser = argparse.ArgumentParser(description="Podesi CouchDB i Elasticsearch okruzenje.")
    parser.add_argument(
        "--recreate-es",
        action="store_true",
        help="Obrisi i ponovo kreiraj Elasticsearch indeks.",
    )
    args = parser.parse_args()

    try:
        setup_couchdb()
        setup_elasticsearch(recreate=args.recreate_es)
    except requests.RequestException as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1

    print("Okruzenje je spremno.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
