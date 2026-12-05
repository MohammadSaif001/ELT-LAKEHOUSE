import os
import re

from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)

# Matches both 4-field and 5-field (with run/batch/exec context) log lines
LOG_PATTERN = re.compile(
    r"(?P<timestamp>[^|]+)\s*\|\s*"
    r"(?P<level>\w+)\s*\|\s*"
    r"(?P<logger>[^|]+)\s*\|\s*"
    r"(?:(?P<context>run=[^|]+)\s*\|\s*)?"
    r"(?P<message>.*)"
)

CANONICAL_DATASETS = {
    "customer": "customers",
    "customers": "customers",
    "geolocation": "geolocation",
    "geolocations": "geolocation",
    "order": "orders",
    "orders": "orders",
    "order item": "order_items",
    "order_item": "order_items",
    "order items": "order_items",
    "order_items": "order_items",
    "payment": "payments",
    "payments": "payments",
    "product": "products",
    "products": "products",
    "review": "reviews",
    "reviews": "reviews",
    "seller": "sellers",
    "sellers": "sellers",
}

_DATASET_PATTERN = (
    r"order[\s_]+items?|customers?|geolocations?|orders?|"
    r"payments?|products?|reviews?|sellers?"
)

_GEN_DATASET_RE = re.compile(
    rf"\b({_DATASET_PATTERN})\s+dataset\s+generated\s+successfully",
    re.IGNORECASE,
)
_DELTA_WRITE_RE = re.compile(
    rf"/(bronze|silver|quarantine)/({_DATASET_PATTERN})(?:_delta|_silver|_)",
    re.IGNORECASE,
)
_STAGE_START_RE = re.compile(r"^starting\s+stage:\s*(\w+)", re.IGNORECASE)
_STAGE_DONE_RE = re.compile(
    r"^completed\s+s[at]+age:\s*(\w+)\s+in\s+([\d.]+)\s+seconds",
    re.IGNORECASE,
)


def parse_line(line: str) -> dict | None:
    match = LOG_PATTERN.match(line)
    return match.groupdict() if match else None


def extract_records(message: str) -> int | None:
    match = re.search(r"records\s*=\s*(\d+)", message, re.IGNORECASE)
    return int(match.group(1)) if match else None


def _normalize_dataset(raw: str) -> str:
    key = re.sub(r"\s+", " ", raw.strip().lower())
    return CANONICAL_DATASETS.get(key, key.replace(" ", "_"))


def _empty_report() -> dict:
    return {
        "pipeline_name": "ELT Pipeline",
        "execution_id": None,
        "batch_id": None,
        "environment": os.getenv("APP_ENV", "local"),
        "status": "UNKNOWN",
        "start_time": None,
        "end_time": None,
        "duration": None,
        "layers": {
            "bronze": {"status": "NOT EXECUTED", "duration": None},
            "silver": {"status": "NOT EXECUTED", "duration": None},
            "gold": {"status": "NOT EXECUTED", "duration": None},
        },
        "datasets": {},
        "errors": [],
    }


def _ensure_layer(report: dict, name: str) -> dict:
    if name not in report["layers"]:
        report["layers"][name] = {"status": "NOT EXECUTED", "duration": None}
    return report["layers"][name]


def _ensure_dataset(report: dict, raw_name: str) -> dict:
    name = _normalize_dataset(raw_name)
    existing = report["datasets"].get(name)
    if isinstance(existing, dict):
        return existing
    entry = {
        "records": existing if isinstance(existing, int) else 0,
        "failed": 0,
        "skipped": 0,
    }
    report["datasets"][name] = entry
    return entry


def generate_report() -> dict:
    logger.info("generate_report started")
    report = _empty_report()

    with open("logs/application.log", "r", encoding="utf-8") as file:
        for line in file:
            data = parse_line(line)
            if data is None:
                continue

            timestamp = data["timestamp"].strip()
            level = data["level"].strip().upper()
            context = (data.get("context") or "").strip()
            message = data["message"].strip()
            message_lower = message.lower()

            # 1. Pipeline lifecycle
            if "starting elt pipeline" in message_lower:
                report = _empty_report()
                report["start_time"] = timestamp
                report["status"] = "RUNNING"

            elif "elt pipeline completed successfully" in message_lower:
                report["end_time"] = timestamp
                report["status"] = "SUCCESS"
                duration_match = re.search(
                    r"in\s+([\d.]+)\s+seconds", message, re.IGNORECASE
                )
                if duration_match:
                    report["duration"] = float(duration_match.group(1))

            elif "pipeline failed with a critical error" in message_lower:
                report["end_time"] = timestamp
                report["status"] = "FAILED"
                report["errors"].append(
                    {"timestamp": timestamp, "level": level, "message": message}
                )

            # 2. Extract run_id and batch_id from log context (ignoring "-")
            if report["execution_id"] is None:
                run_match = re.search(r"\brun=([^\s|]+)", context)
                if run_match and run_match.group(1) != "-":
                    report["execution_id"] = run_match.group(1)

            if report["batch_id"] is None:
                batch_match = re.search(r"\bbatch=([^\s|]+)", context)
                if batch_match and batch_match.group(1) != "-":
                    report["batch_id"] = batch_match.group(1)

            # 3. Orchestrator stage lifecycle (pool, dataset, bronze, silver, gold, serve_gold)
            start_match = _STAGE_START_RE.match(message)
            done_match = _STAGE_DONE_RE.match(message)

            if start_match:
                stage = start_match.group(1).lower()
                _ensure_layer(report, stage)["status"] = "RUNNING"
            elif done_match:
                stage = done_match.group(1).lower()
                layer_info = _ensure_layer(report, stage)
                layer_info["status"] = "SUCCESS"
                layer_info["duration"] = float(done_match.group(2))
            else:
                # Fallback for job-level status/failure logs
                layer = None
                if "starting bronze ingestion" in message_lower:
                    layer = "bronze"
                    _ensure_layer(report, layer)["status"] = "RUNNING"
                elif "ingestion functions completed successfully" in message_lower:
                    layer = "bronze"
                    _ensure_layer(report, layer)["status"] = "SUCCESS"
                elif "ingestion failed" in message_lower:
                    layer = "bronze"
                    _ensure_layer(report, layer)["status"] = "FAILED"
                elif "starting silver layer processing" in message_lower:
                    layer = "silver"
                    _ensure_layer(report, layer)["status"] = "RUNNING"
                elif (
                    "silver layer processing completed successfully" in message_lower
                    or "all data validations completed successfully" in message_lower
                ):
                    layer = "silver"
                    _ensure_layer(report, layer)["status"] = "SUCCESS"
                elif "silver layer processing failed" in message_lower:
                    layer = "silver"
                    _ensure_layer(report, layer)["status"] = "FAILED"
                elif "starting gold layer build" in message_lower:
                    layer = "gold"
                    _ensure_layer(report, layer)["status"] = "RUNNING"
                elif "gold layer build completed successfully" in message_lower:
                    layer = "gold"
                    _ensure_layer(report, layer)["status"] = "SUCCESS"
                elif "gold layer build failed" in message_lower:
                    layer = "gold"
                    _ensure_layer(report, layer)["status"] = "FAILED"
                elif "postgres gold publish completed" in message_lower:
                    layer = "serve_gold"
                    _ensure_layer(report, layer)["status"] = "SUCCESS"

                if layer:
                    duration_match = re.search(
                        r"duration_s\s*=\s*([\d.]+)", message, re.IGNORECASE
                    )
                    if duration_match:
                        _ensure_layer(report, layer)["duration"] = float(
                            duration_match.group(1)
                        )

            # 4. Dataset record counts from generator logs
            gen_match = _GEN_DATASET_RE.search(message)
            if gen_match:
                records = extract_records(message)
                if records is not None:
                    entry = _ensure_dataset(report, gen_match.group(1))
                    entry["records"] = records

            # 5. Dataset & quarantine counts from Bronze/Silver Delta writer logs
            if "dataframe written to delta lake" in message_lower:
                records = extract_records(message)
                if records is not None:
                    delta_match = _DELTA_WRITE_RE.search(message)
                    if delta_match:
                        zone = delta_match.group(1).lower()
                        entry = _ensure_dataset(report, delta_match.group(2))
                        if zone == "quarantine":
                            entry["failed"] += records
                        else:
                            entry["records"] = records

    return report
