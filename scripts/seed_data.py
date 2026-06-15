"""Generise sinteticki dataset i ubacuje ga u CouchDB."""

import argparse
import random
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

from config import (
    BRANDS,
    BULK_BATCH_SIZE,
    CATEGORIES,
    COUCHDB_URL,
    DB_NAME,
    DEFAULT_DOC_COUNT,
    RANDOM_SEED,
    TAGS,
)


def generate_product(index: int, rng: random.Random) -> dict:
    category = rng.choice(CATEGORIES)
    brand = rng.choice(BRANDS)
    price = round(rng.uniform(5.0, 500.0), 2)
    created_at = datetime.now(timezone.utc) - timedelta(days=rng.randint(0, 730))

    return {
        "_id": f"product_{index:06d}",
        "type": "product",
        "name": f"{brand} {category.title()} Item {index}",
        "category": category,
        "brand": brand,
        "price": price,
        "rating": round(rng.uniform(1.0, 5.0), 1),
        "in_stock": rng.choice([True, False]),
        "tags": rng.sample(TAGS, k=rng.randint(2, 4)),
        "description": (
            f"High quality {category} product from {brand}. "
            f"Suitable for daily use with premium features and reliable performance."
        ),
        "created_at": created_at.isoformat(),
    }


def clear_database() -> None:
    response = requests.delete(f"{COUCHDB_URL}/{DB_NAME}", timeout=60)
    if response.status_code not in (200, 202):
        response.raise_for_status()


def seed_documents(count: int, clear: bool = False) -> float:
    if clear:
        clear_database()
        setup_response = requests.put(f"{COUCHDB_URL}/{DB_NAME}", timeout=30)
        if setup_response.status_code not in (200, 201, 412):
            setup_response.raise_for_status()

    rng = random.Random(RANDOM_SEED)
    started = time.perf_counter()

    for batch_start in range(1, count + 1, BULK_BATCH_SIZE):
        batch_end = min(batch_start + BULK_BATCH_SIZE, count + 1)
        docs = [generate_product(i, rng) for i in range(batch_start, batch_end)]
        response = requests.post(
            f"{COUCHDB_URL}/{DB_NAME}/_bulk_docs",
            json={"docs": docs},
            timeout=120,
        )
        response.raise_for_status()
        for item in response.json():
            if "error" in item:
                raise RuntimeError(f"CouchDB bulk greska: {item}")

    elapsed = time.perf_counter() - started
    print(f"Ubaceno {count} dokumenata u CouchDB za {elapsed:.2f}s")
    return elapsed


def main() -> int:
    parser = argparse.ArgumentParser(description="Generisi i ubaci test podatke u CouchDB.")
    parser.add_argument(
        "--count",
        type=int,
        default=DEFAULT_DOC_COUNT,
        help=f"Broj dokumenata (default: {DEFAULT_DOC_COUNT}).",
    )
    parser.add_argument(
        "--clear",
        action="store_true",
        help="Obrisi postojecu bazu prije seed-a.",
    )
    args = parser.parse_args()

    if args.count < 1:
        print("Broj dokumenata mora biti veci od 0.", file=sys.stderr)
        return 1

    try:
        seed_documents(args.count, clear=args.clear)
    except (requests.RequestException, RuntimeError) as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
