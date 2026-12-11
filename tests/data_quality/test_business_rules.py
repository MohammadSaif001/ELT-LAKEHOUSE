from datetime import datetime

from elt_lakehouse.generators.base.data_loading import load_generated_data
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
CUSTOMER_WITH_ID: str = get_test_file("generated_customers_data.parquet")
SELLER_WITH_ID: str = get_test_file("generated_sellers_data.parquet")
PRODUCT_WITH_ID: str = get_test_file("generated_products_data.parquet")
ORDER_ITEMS_WITH_ID: str = get_test_file("generated_order_items_data.parquet")
PAYMENTS_WITH_ID: str = get_test_file("generated_payments_data.parquet")


def test_cancelled_orders_have_no_delivery() -> None:
    orders = load_generated_data(ORDER_WITH_ID)
    for order in orders:
        if order["order_status"] == "canceled":
            assert order["order_delivered_customer_date"] is None


def test_delivered_orders_have_delivery_date() -> None:
    orders = load_generated_data(ORDER_WITH_ID)
    for order in orders:
        if order["order_status"] == "delivered":
            assert order["order_delivered_customer_date"] is not None


def test_review_only_for_delivered_orders() -> None:

    orders = load_generated_data(ORDER_WITH_ID)
    reviews = load_generated_data(REVIEW_WITH_ID)
    order_status_map = {order["order_id"]: order["order_status"] for order in orders}
    for review in reviews:
        assert order_status_map[review["order_id"]] == "delivered"


def test_payment_values_is_greater_than_zero() -> None:
    payments = load_generated_data(PAYMENTS_WITH_ID)
    for payment in payments:
        assert payment["payment_value"] > 0


def test_order_have_at_least_one_item() -> None:

    orders = load_generated_data(ORDER_WITH_ID)
    order_items = load_generated_data(ORDER_ITEMS_WITH_ID)

    order_ids: set[str] = {order["order_id"] for order in orders}

    order_ids_with_items: set[str] = {item["order_id"] for item in order_items}

    missing_order_ids: set[str] = order_ids - order_ids_with_items
    assert not missing_order_ids, f"Orders with no items: {missing_order_ids}"


def test_purchase_timestamps_are_valid() -> None:
    orders = load_generated_data(ORDER_WITH_ID)
    for order in orders:
        if order["order_status"] != "delivered":
            continue
        purchase = datetime.fromisoformat(order["order_purchase_timestamp"])
        approved = datetime.fromisoformat(order["order_approved_at"])
        delivered = datetime.fromisoformat(order["order_delivered_customer_date"])
        assert purchase <= approved <= delivered, (
            f"Timestamps for order {order['order_id']} are inconsistent: "
            f"purchase={purchase}, approved={approved}, delivered={delivered}"
        )
