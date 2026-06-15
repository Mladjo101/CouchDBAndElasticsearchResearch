"""Zajednicka konfiguracija za SIVBP CouchDB + Elasticsearch eksperiment."""

COUCHDB_URL = "http://admin:admin@localhost:5984"
ES_URL = "http://localhost:9200"
DB_NAME = "products"
ES_INDEX = "products"

DEFAULT_DOC_COUNT = 1000
BULK_BATCH_SIZE = 100
ES_BULK_BATCH_SIZE = 500
ES_BULK_RETRIES = 8
ES_BULK_RETRY_DELAY_SEC = 2
BENCHMARK_ITERATIONS = 30
RANDOM_SEED = 42

# Zajednicki parametri upita (isti semanticki test u oba scenarija)
SAMPLE_DOC_INDEX = 500
SEARCH_CATEGORY = "electronics"
SEARCH_BRAND = "Samsung"
SEARCH_TEXT = "premium reliable performance"
INSERT_BATCH_SIZE = 100
SINGLE_INSERT_OFFSET = 10_000

# CouchDB view warmup (nakon seed-a; raste sa velicinom baze)
VIEW_WARMUP_BASE_TIMEOUT_SEC = 600       # 10 min minimum
VIEW_WARMUP_EXTRA_PER_100K_SEC = 600     # +10 min po svakih 100k dokumenata
VIEW_WARMUP_REQUEST_TIMEOUT_SEC = 600    # timeout jednog HTTP poziva

CATEGORIES = ["electronics", "clothing", "books", "sports", "home"]
BRANDS = ["Logitech", "Samsung", "Nike", "Adidas", "Sony", "Apple", "Dell", "IKEA"]
TAGS = ["wireless", "office", "gaming", "premium", "budget", "outdoor", "smart", "eco"]
