"""
scripts/ingest_uci_dataset.py
──────────────────────────────
Download UCI Online Retail II, normalise into product catalog + replay events.

Outputs
  data/processed/products.csv        200 unique products (deterministic UUIDs)
  data/processed/movements_seed.csv  10 000 historical sales as movement events

Usage
  pip install -r scripts/requirements.txt
  python scripts/ingest_uci_dataset.py
"""

import hashlib
import os
import sys
import uuid
import zipfile
from pathlib import Path

import pandas as pd
import requests
from tqdm import tqdm

# ── Paths ─────────────────────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
PROCESSED_DIR = ROOT / "data" / "processed"
RAW_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

EXCEL_FILE = RAW_DIR / "online_retail_II.xlsx"
UCI_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
ZIP_FILE = RAW_DIR / "online_retail_II.zip"

NUM_PRODUCTS = 200
NUM_REPLAY_EVENTS = 10_000

# ── Category keyword rules ────────────────────────────────────────────────────
_CATEGORY_RULES: list[tuple[str, list[str]]] = [
    ("HOME_DECOR",  ["CANDLE", "LANTERN", "HOLDER", "VASE", "FRAME", "MIRROR", "CLOCK", "LIGHT"]),
    ("KITCHENWARE", ["MUG", "CUP", "PLATE", "BOWL", "TEAPOT", "CUTLERY", "KITCHEN", "JAR", "BOTTLE"]),
    ("STATIONERY",  ["PENCIL", "PEN", "NOTEBOOK", "CARD", "BOOK", "CALENDAR", "STICKER"]),
    ("TEXTILE",     ["BAG", "TOTE", "APRON", "CUSHION", "THROW", "BLANKET", "WRAP", "SCARF"]),
    ("TOY_GAME",    ["GAME", "TOY", "DOLL", "PUPPET", "PUZZLE", "PLAY"]),
    ("SEASONAL",    ["CHRISTMAS", "EASTER", "HALLOWEEN", "BIRTHDAY", "WREATH", "ADVENT"]),
    ("GARDEN",      ["GARDEN", "PLANT", "PEBBLE", "SEED", "GROW", "SOIL"]),
]


def _categorise(description: str) -> str:
    desc = description.upper()
    for category, keywords in _CATEGORY_RULES:
        if any(kw in desc for kw in keywords):
            return category
    return "GENERAL"


def _deterministic_uuid(sku: str) -> str:
    """MD5(sku) → UUID so product_id is identical across re-runs."""
    return str(uuid.UUID(hashlib.md5(f"product:{sku}".encode()).hexdigest()))


# ── Download ──────────────────────────────────────────────────────────────────

def download_dataset() -> None:
    if EXCEL_FILE.exists():
        print(f"[skip] Dataset already at {EXCEL_FILE}")
        return

    if not ZIP_FILE.exists():
        print(f"Downloading UCI Online Retail II …\n  {UCI_URL}")
        try:
            response = requests.get(UCI_URL, stream=True, timeout=300)
            response.raise_for_status()
        except requests.RequestException as exc:
            print(
                f"\n[ERROR] Download failed: {exc}\n"
                "Manual fallback: download the file from\n"
                "  https://archive.ics.uci.edu/dataset/502/online+retail+ii\n"
                f"and place the .xlsx inside {RAW_DIR}\n"
                f"as {EXCEL_FILE.name}"
            )
            sys.exit(1)

        total = int(response.headers.get("content-length", 0))
        with open(ZIP_FILE, "wb") as f, tqdm(
            total=total, unit="B", unit_scale=True, desc="download"
        ) as bar:
            for chunk in response.iter_content(chunk_size=1 << 16):
                f.write(chunk)
                bar.update(len(chunk))

    print("Extracting …")
    with zipfile.ZipFile(ZIP_FILE, "r") as z:
        xlsx_names = [n for n in z.namelist() if n.lower().endswith(".xlsx")]
        if not xlsx_names:
            raise RuntimeError("No .xlsx found inside the downloaded zip.")
        z.extract(xlsx_names[0], RAW_DIR)
        extracted = RAW_DIR / xlsx_names[0]
        if extracted != EXCEL_FILE:
            extracted.rename(EXCEL_FILE)
    print(f"Saved to {EXCEL_FILE}")


# ── Load & clean ──────────────────────────────────────────────────────────────

def load_raw() -> pd.DataFrame:
    print("Loading Excel (this may take ~30 s) …")
    frames = []
    for sheet in ["Year 2009-2010", "Year 2010-2011"]:
        df = pd.read_excel(EXCEL_FILE, sheet_name=sheet, dtype=str)
        frames.append(df)
    raw = pd.concat(frames, ignore_index=True)
    print(f"  Loaded {len(raw):,} rows across both sheets.")
    return raw


def clean_raw(raw: pd.DataFrame) -> pd.DataFrame:
    # Normalise column names
    raw.columns = [c.strip().lower().replace(" ", "_") for c in raw.columns]

    # Map known UCI column name variants
    rename = {
        "invoice": "invoice",
        "stockcode": "sku",
        "stock_code": "sku",
        "description": "description",
        "quantity": "quantity",
        "invoicedate": "invoice_date",
        "invoice_date": "invoice_date",
        "price": "unit_price",
        "unitprice": "unit_price",
        "customer_id": "customer_id",
        "customerid": "customer_id",
        "country": "country",
    }
    raw = raw.rename(columns={k: v for k, v in rename.items() if k in raw.columns})

    required = {"invoice", "sku", "description", "quantity", "unit_price"}
    missing = required - set(raw.columns)
    if missing:
        raise ValueError(f"Missing columns after normalisation: {missing}")

    # Drop cancellations and empty rows
    raw = raw[~raw["invoice"].astype(str).str.startswith("C")]
    raw = raw.dropna(subset=["sku", "description"])

    # Coerce numerics
    raw["quantity"] = pd.to_numeric(raw["quantity"], errors="coerce")
    raw["unit_price"] = pd.to_numeric(raw["unit_price"], errors="coerce")
    raw = raw[(raw["quantity"] > 0) & (raw["unit_price"] > 0)]

    # Clean text
    raw["description"] = raw["description"].str.strip().str.title()
    raw["sku"] = raw["sku"].str.strip().str.upper()

    # Drop test / service rows
    raw = raw[
        ~raw["description"].str.contains(
            r"TEST|SAMPLE|POSTAGE|MANUAL|ADJUST|AMAZON|BANK", case=False, na=False, regex=True
        )
    ]
    # SKUs that are clearly non-product (e.g. "DOT", "AMAZONFEE", "M", "B")
    raw = raw[raw["sku"].str.match(r"^\d{4,6}[A-Z]?$")]

    # Sort by invoice_date descending for replay later
    if "invoice_date" in raw.columns:
        raw["invoice_date"] = pd.to_datetime(raw["invoice_date"], errors="coerce")
        raw = raw.sort_values("invoice_date", ascending=False, kind="stable")

    return raw


# ── Build product catalog ─────────────────────────────────────────────────────

def build_products(clean: pd.DataFrame) -> pd.DataFrame:
    agg = (
        clean.groupby("sku")
        .agg(
            description=("description", lambda x: x.mode().iloc[0]),
            unit_price=("unit_price", "median"),
            sales_count=("quantity", "sum"),
        )
        .reset_index()
    )
    # Price sanity filter
    agg = agg[(agg["unit_price"] >= 0.10) & (agg["unit_price"] <= 500.0)]
    # Top-N by sales volume
    top = agg.nlargest(NUM_PRODUCTS, "sales_count").copy()

    top["product_id"] = top["sku"].apply(_deterministic_uuid)
    top["name"] = top["description"]
    top["category"] = top["description"].apply(_categorise)
    top["unit_price"] = top["unit_price"].round(2)

    return top[["product_id", "sku", "name", "category", "unit_price"]]


# ── Build replay events ───────────────────────────────────────────────────────

def build_replay_events(clean: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    """
    Select the most recent sales rows for the chosen SKUs and shape them into
    inventory_movements-compatible rows (movement_type=sale, quantity_delta<0).

    NOTE: movements_seed.csv is NOT loaded at seed time.
    It is reserved for Phase 4 load testing only.
    """
    valid_skus = set(products["sku"])
    events = clean[clean["sku"].isin(valid_skus)].head(NUM_REPLAY_EVENTS).copy()

    sku_to_id = products.set_index("sku")["product_id"].to_dict()
    events["product_id"] = events["sku"].map(sku_to_id)
    events["movement_type"] = "sale"
    events["quantity_delta"] = -events["quantity"].astype(int)
    # Unique operation_id per row, derived deterministically (FR-010: bit-identical re-runs)
    events["operation_id"] = [
        str(uuid.UUID(hashlib.md5(f"replay:{i}:{sku}".encode()).hexdigest()))
        for i, sku in enumerate(events["sku"])
    ]

    return events[["operation_id", "product_id", "movement_type", "quantity_delta"]]


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    download_dataset()
    raw = load_raw()
    clean = clean_raw(raw)
    print(f"  After cleaning: {len(clean):,} rows, {clean['sku'].nunique():,} unique SKUs.")

    products = build_products(clean)
    print(f"  Product catalog: {len(products)} products selected.")

    replay = build_replay_events(clean, products)
    print(f"  Replay events: {len(replay):,} rows.")

    products_path = PROCESSED_DIR / "products.csv"
    replay_path = PROCESSED_DIR / "movements_seed.csv"
    products.to_csv(products_path, index=False)
    replay.to_csv(replay_path, index=False)
    print(f"\nWrote:\n  {products_path}\n  {replay_path}")


if __name__ == "__main__":
    main()
