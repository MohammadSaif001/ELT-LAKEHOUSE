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
ORDER_ITEMS_WITH_ID: str = get_test_file("generated_order_items_data.parquet")
PAYMENTS_WITH_ID: str = get_test_file("generated_payments_data.parquet")
CUSTOMER_WITH_ID: str = get_test_file("generated_customers_data.parquet")
SELLER_WITH_ID: str = get_test_file("generated_sellers_data.parquet")
PRODUCT_WITH_ID: str = get_test_file("generated_products_data.parquet")
GEOLOCATION_WITH_ID: str = get_test_file("generated_geolocation_data.parquet")


def test_order_customer_fk() -> None:  # 1
    customers = load_generated_data(CUSTOMER_WITH_ID)
    orders = load_generated_data(ORDER_WITH_ID)

    customer_ids: set[str] = {customer["customer_id"] for customer in customers}

    for order in orders:
        assert order["customer_id"] in customer_ids


def test_order_item_order_fk() -> None:  # 2
    orders = load_generated_data(ORDER_WITH_ID)
    items = load_generated_data(ORDER_ITEMS_WITH_ID)

    order_ids: set[str] = {order["order_id"] for order in orders}

    for item in items:
        assert item["order_id"] in order_ids


def test_customer_geolocation_fk() -> None:  # 3
    customers = load_generated_data(CUSTOMER_WITH_ID)
    geolocations = load_generated_data(GEOLOCATION_WITH_ID)

    geolocation_ids: set[str] = {
        geolocation["geolocation_zip_code_prefix"] for geolocation in geolocations
    }

    for customer in customers:
        assert customer["customer_zip_code_prefix"] in geolocation_ids


def test_order_item_product_fk() -> None:  # 4
    products = load_generated_data(PRODUCT_WITH_ID)
    order_items = load_generated_data(ORDER_ITEMS_WITH_ID)

    product_ids: set[str] = {product["product_id"] for product in products}

    for item in order_items:
        assert item["product_id"] in product_ids


def test_payment_order_fk() -> None:  # 5
    payments = load_generated_data(PAYMENTS_WITH_ID)
    orders = load_generated_data(ORDER_WITH_ID)

    order_ids: set[str] = {order["order_id"] for order in orders}

    for payment in payments:
        assert payment["order_id"] in order_ids


def test_review_order_fk() -> None:  # 6
    reviews = load_generated_data(REVIEW_WITH_ID)
    orders = load_generated_data(ORDER_WITH_ID)

    order_ids: set[str] = {order["order_id"] for order in orders}

    for review in reviews:
        assert review["order_id"] in order_ids
