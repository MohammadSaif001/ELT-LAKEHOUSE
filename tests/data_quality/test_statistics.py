from collections import Counter

from elt_lakehouse.generators.base.data_loading import load_generated_data
from elt_lakehouse.generators.base.distribution_loader import load_distribution

# Helpler function to calculate the distribution of values in a given column of a list of dictionaries.

from elt_lakehouse.tracking.context import get_latest_stage_event


def get_test_file(file: str) -> str:
    events = get_latest_stage_event(stage="dataset", event_type="STAGE_SUCCEEDED")
    if not isinstance(events, dict):
        raise TypeError(f"Expected dict, got {type(events).__name__}")
    batch_id = events.get("batch_id")
    if not batch_id or batch_id == "-":
        raise ValueError("No valid batch_id found in STAGE_SUCCEEDED events.")
    return f"{batch_id}/{file}"


ORDER_WITH_ID: str = get_test_file("generated_orders_data.parquet")
REVIEW_WITH_ID: str = get_test_file("generated_reviews_data.parquet")
ORDER_ITEMS_WITH_ID: str = get_test_file("generated_order_items_data.parquet")
PAYMENTS_WITH_ID: str = get_test_file("generated_payments_data.parquet")
CUSTOMER_WITH_ID: str = get_test_file("generated_customers_data.parquet")
SELLER_WITH_ID: str = get_test_file("generated_sellers_data.parquet")
PRODUCT_WITH_ID: str = get_test_file("generated_products_data.parquet")
GEOLOCATION_WITH_ID: str = get_test_file("generated_geolocation_data.parquet")


def calculate_distribution(rows, column) -> dict[str, float]:

    counts: Counter = Counter(row[column] for row in rows)

    total: int = len(rows)

    return {str(key): value / total for key, value in counts.items()}


def test_order_status_distribution() -> None:

    historical = load_distribution("order_status_distribution.json")
    orders = load_generated_data(ORDER_WITH_ID)
    generated = calculate_distribution(orders, "order_status")

    for status in historical:
        assert abs(generated.get(status, 0) - historical[status]) < 0.05, (
            f"Distribution mismatch for {status}: "
            f"generated={generated.get(status, 0):.3f}, "
            f"historical={historical[status]:.3f}"
        )


def test_payment_type_distribution():
    historical = load_distribution("payment_type_distribution.json")
    payments = load_generated_data(PAYMENTS_WITH_ID)
    generated = calculate_distribution(payments, "payment_type")
    for payment_type in historical:
        assert abs(generated.get(payment_type, 0) - historical[payment_type]) < 0.05, (
            f"Distribution mismatch for {payment_type}: "
            f"generated={generated.get(payment_type, 0):.3f}, "
            f"historical={historical[payment_type]:.3f}"
        )


def test_product_category_distribution():
    historical = load_distribution("product_category_distribution.json")
    products = load_generated_data(PRODUCT_WITH_ID)
    generated = calculate_distribution(products, "product_category_name")

    for category in historical:
        assert abs(generated.get(category, 0) - historical[category]) < 0.05, (
            f"Distribution mismatch for {category}: "
            f"generated={generated.get(category, 0):.3f}, "
            f"historical={historical[category]:.3f}"
        )


def test_review_score_distribution():
    historical = load_distribution("review_score_distribution.json")
    reviews = load_generated_data(REVIEW_WITH_ID)
    generated = calculate_distribution(reviews, "review_score")

    for score in historical:
        assert abs(generated.get(score, 0) - historical[score]) < 0.05, (
            f"Distribution mismatch for {score}: "
            f"generated={generated.get(score, 0):.3f}, "
            f"historical={historical[score]:.3f}"
        )
