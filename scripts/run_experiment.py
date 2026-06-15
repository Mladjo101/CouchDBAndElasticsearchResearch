"""Pokrece kompletan eksperiment: setup -> seed -> sync -> benchmark."""

import argparse
import sys
from pathlib import Path

from benchmark import main as benchmark_main
from seed_data import seed_documents
from setup_environment import setup_couchdb, setup_elasticsearch
from sync_to_es import sync_documents


def main() -> int:
    parser = argparse.ArgumentParser(description="Pokreni kompletan SIVBP eksperiment.")
    parser.add_argument("--count", type=int, default=1000, help="Broj dokumenata za seed.")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="CSV izlaz za benchmark (default: results/benchmark_<count>.csv).",
    )
    parser.add_argument(
        "--skip-seed",
        action="store_true",
        help="Preskoci brisanje i seed (koristi postojecu CouchDB bazu).",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=None,
        help="Broj ponavljanja po benchmark testu (default: iz config.py).",
    )
    parser.add_argument(
        "--skip-sync",
        action="store_true",
        help="Preskoci sinhronizaciju CouchDB -> ES (koristi postojeci ES indeks).",
    )
    args = parser.parse_args()

    output = args.output or Path(f"../results/benchmark_{args.count}.csv")

    try:
        print("1/5 Elasticsearch setup...")
        setup_elasticsearch(recreate=not args.skip_seed)

        if not args.skip_seed:
            print("2/5 Seed podataka...")
            seed_documents(args.count, clear=True)
        else:
            print("2/5 Seed podataka... preskoceno (--skip-seed)")

        # Mora POSLIJE seed-a: clear brise bazu zajedno s view-ovima i indeksima.
        print("3/5 CouchDB setup (indeksi + view-ovi)...")
        setup_couchdb()

        if args.skip_sync:
            print("4/5 Sinhronizacija u Elasticsearch... preskoceno (--skip-sync)")
        else:
            print("4/5 Sinhronizacija u Elasticsearch...")
            sync_documents()

        print("5/5 Benchmark...")
        benchmark_args = ["benchmark.py", "--output", str(output), "--skip-sync"]
        if args.iterations is not None:
            benchmark_args.extend(["--iterations", str(args.iterations)])
        sys.argv = benchmark_args
        return benchmark_main()
    except Exception as exc:
        print(f"Greska: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
