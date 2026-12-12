from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)
import random
from datetime import datetime, timedelta

from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.generators.base.distribution_loader import (
    load_distribution,
    random_from_list,
    weighted_choice,
)
from elt_lakehouse.generators.base.generator_base import generate_id
from elt_lakehouse.generators.base.pool_manager import load_pool_column

# Order status distribution
ORDER_STATUS_DIST = load_distribution("order_status_distribution.json")

# Order purchase timestamp hours distributions
ORDER_PURCHASE_TIMESTAMP_HOURS = load_distribution(
    "order_purchase_hours_distribution.json"
)

# Order purchase timestamp weekday distributions
ORDER_PURCHASE_TIMESTAMP_WEEKDAYS = load_distribution(
    "order_purchase_weekdays_distribution.json"
)

# Order purchase timestamp month distributions
ORDER_PURCHASE_TIMESTAMP_MONTHS = load_distribution(
    "order_purchase_month_distribution.json"
)

# Order estimated delivery delay distribution
ORDER_ESTIMATED_DELIVERY_DELAY_DIST = load_distribution(
    "order_estimated_delivery_delay_distribution.json"
)

# Order carrier delay distribution
ORDER_CARRIER_DELAY_DIST = load_distribution("order_carrier_delay_distribution.json")

# Order delivery delay distribution
ORDER_DELIVERY_DELAY_DIST = load_distribution("order_delivery_delay_distribution.json")

# Order approval delay distribution
ORDER_APPROVED_STATS = load_distribution("order_approval_delay_stats.json")

GEN_CONFIG = load_yaml("generator_config.yaml")

GEN_CONFIG_STATUS = GEN_CONFIG["order_status"]

DELAY_MODELS = GEN_CONFIG["delay_models"]

WEEKDAY_MAP: dict[str, int] = {
    "Monday": 0,
    "Tuesday": 1,
    "Wednesday": 2,
    "Thursday": 3,
    "Friday": 4,
    "Saturday": 5,
    "Sunday": 6,
}

GENERATION_YEARS = GEN_CONFIG["generation"]["years"]
GENERATION_DAY_RANGE = GEN_CONFIG["generation"]["day_of_month"]
CUTOFF_DATE = datetime.fromisoformat(GEN_CONFIG["generation"]["cutoff"])
CUTOFF_STEP_DAYS = GEN_CONFIG["generation"]["cutoff_step_days"]


def get_customer_pool() -> list[str]:
    logger.debug("Loading customer pool for order generation")
    return load_pool_column("customer_pool.parquet", "customer_id")


def generate_order_purchase_timestamp() -> datetime:
    logger.debug("Generating order purchase timestamp")
    target_weekday: str = weighted_choice(ORDER_PURCHASE_TIMESTAMP_WEEKDAYS)
    target_value: int = WEEKDAY_MAP[target_weekday]

    year: int = int(random_from_list(GENERATION_YEARS))
    month: int = int(weighted_choice(ORDER_PURCHASE_TIMESTAMP_MONTHS))
    day: int = random.randint(*GENERATION_DAY_RANGE)

    hour = int(weighted_choice(ORDER_PURCHASE_TIMESTAMP_HOURS))
    minute: int = random.randint(0, 59)
    second: int = random.randint(0, 59)

    dt = datetime(year, month, day, hour, minute, second)
    diff = target_value - dt.weekday()

    date = dt + timedelta(days=diff)

    while date > CUTOFF_DATE:
        date -= timedelta(days=CUTOFF_STEP_DAYS)

    return date


def generate_approved_timestamp(purchase_timestamp: datetime) -> datetime:
    logger.debug("Generating order approval timestamp")
    # Lognormal distribution: mean 10.42, std 26.04 -> mu = 1.35, sigma = 1.4
    MU = DELAY_MODELS["approved_delay"]["lognormal_mu"]
    SIGMA = DELAY_MODELS["approved_delay"]["lognormal_sigma"]
    MIN_HOURS = DELAY_MODELS["approved_delay"]["min_hours"]
    MAX_HOURS = DELAY_MODELS["approved_delay"]["max_hours"]

    _delay_hours: int = round(random.lognormvariate(MU, SIGMA))
    delay_hours: int = max(
        MIN_HOURS, min(MAX_HOURS, _delay_hours)
    )  # Bound it to at most 30 days
    return purchase_timestamp + timedelta(hours=delay_hours)


def generate_delivered_carrier_date(approved_at: datetime) -> datetime:
    logger.debug("Generating carrier delivery timestamp")
    delay: float = float(weighted_choice(ORDER_CARRIER_DELAY_DIST))
    return approved_at + timedelta(days=delay)


def generate_delivered_customer_date(delivered_carrier_date: datetime) -> datetime:
    logger.debug("Generating customer delivery timestamp")
    delay: float = float(weighted_choice(ORDER_DELIVERY_DELAY_DIST))
    return delivered_carrier_date + timedelta(days=delay)


def generate_estimated_delivery_date(purchase_timestamp: datetime) -> datetime:
    logger.debug("Generating estimated delivery timestamp")
    delay: float = float(weighted_choice(ORDER_ESTIMATED_DELIVERY_DELAY_DIST))
    return purchase_timestamp + timedelta(days=delay)


def get_customer_id(customer_ids: list[str]) -> str:
    logger.debug("Selecting customer for order: candidates=%d", len(customer_ids))
    customer: str = random.choice(customer_ids)
    return customer


def generate_order(customer_ids: list[str]) -> dict:
    logger.debug("Generating order record")

    order_status = weighted_choice(ORDER_STATUS_DIST)

    purchase_timestamp = generate_order_purchase_timestamp()

    approved_at = None
    delivered_carrier_date = None
    delivered_customer_date = None

    # Estimated delivery date always exists for all orders
    estimated_delivery_date = generate_estimated_delivery_date(purchase_timestamp)

    if order_status in GEN_CONFIG_STATUS["approved_or_later"]:
        approved_at = generate_approved_timestamp(purchase_timestamp)

    if order_status in GEN_CONFIG_STATUS["shipped_or_later"]:
        if approved_at is None:
            raise RuntimeError(
                f"Order status {order_status!r} requires an approval timestamp"
            )
        delivered_carrier_date = generate_delivered_carrier_date(approved_at)

    if order_status in GEN_CONFIG_STATUS["delivered"]:
        if delivered_carrier_date is None:
            raise RuntimeError(
                f"Order status {order_status!r} requires a carrier delivery timestamp"
            )
        delivered_customer_date = generate_delivered_customer_date(
            delivered_carrier_date
        )

    if order_status in GEN_CONFIG_STATUS["unavailable"]:
        approved_at = generate_approved_timestamp(purchase_timestamp)

    return {
        "order_id": generate_id(),
        "customer_id": get_customer_id(customer_ids),
        "order_status": order_status,
        "order_purchase_timestamp": purchase_timestamp.isoformat(
            sep=" ", timespec="seconds"
        ),
        "order_approved_at": (
            approved_at.isoformat(sep=" ", timespec="seconds") if approved_at else None
        ),
        "order_delivered_carrier_date": (
            delivered_carrier_date.isoformat(sep=" ", timespec="seconds")
            if delivered_carrier_date
            else None
        ),
        "order_delivered_customer_date": (
            delivered_customer_date.isoformat(sep=" ", timespec="seconds")
            if delivered_customer_date
            else None
        ),
        "order_estimated_delivery_date": (
            estimated_delivery_date.isoformat(sep=" ", timespec="seconds")
            if estimated_delivery_date
            else None
        ),
    }
