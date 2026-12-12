import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from elt_lakehouse.spark.common.paths import GENERATED_DIR

EXPECTED_TABLES: dict[str, str] = {
    "customers": "generated_customers_data.parquet",
    "sellers": "generated_sellers_data.parquet",
    "products": "generated_products_data.parquet",
    "orders": "generated_orders_data.parquet",
    "order items": "generated_order_items_data.parquet",
    "payments": "generated_payments_data.parquet",
    "reviews": "generated_reviews_data.parquet",
    "geolocations": "generated_geolocation_data.parquet",
}


def ensure_batch_dir(batch_id: str) -> Path:
    batch_dir = GENERATED_DIR / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    return batch_dir


def collect_parquet_row_counts(batch_dir: Path) -> dict[str, dict[str, str]]:
    tables: dict[str, dict[str, str]] = {}
    for table, expected_file in EXPECTED_TABLES.items():
        table_path = batch_dir / expected_file
        if not table_path.is_file():
            raise FileNotFoundError(
                f"Expected table file missing for table '{table}': {table_path}"
            )
        row_count = pq.read_metadata(table_path).num_rows
        tables[table] = {
            "file": expected_file,
            "row_count": row_count,
        }
    return tables


def write_manifest(batch_dir: Path, batch_id: str, run_id: str) -> Path:
    manifest = {
        "batch_id": batch_id,
        "created_by_run_id": run_id,
        "created_at": datetime.now(UTC).isoformat(),
        "status": "COMPLETED",
        "tables": collect_parquet_row_counts(batch_dir),
    }

    tmp_path = batch_dir / "_manifest.json.tmp"
    final_path = batch_dir / "_manifest.json"
    tmp_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    tmp_path.replace(final_path)
    return final_path


def load_manifest(batch_id: str | None = None) -> None | Any:
    if batch_id and batch_id != "-":
        path = GENERATED_DIR / batch_id / "_manifest.json"
        if not path.is_file():
            raise FileNotFoundError(
                f"Manifest not found for batch_id={batch_id}: {path}"
            )
        return json.loads(path.read_text(encoding="utf-8"))

    manifests = sorted(
        GENERATED_DIR.glob("batch_*/_manifest.json"),
        reverse=True,
    )

    for path in manifests:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("status") == "COMPLETED":
            return data
        raise FileNotFoundError(
            f"No COMPLETED batch manifest found under {GENERATED_DIR}"
        )
    return None
