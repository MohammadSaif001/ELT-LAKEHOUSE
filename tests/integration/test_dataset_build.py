from elt_lakehouse.generators.base.data_loading import load_generated_data
from elt_lakehouse.spark.jobs.dataset_job import run_dataset_job


# ========================
# Test the build pipeline
# ========================
def test_build_pipeline(tmp_path):

    manifest_path = run_dataset_job(output_dir=tmp_path)
    batch_dir = manifest_path.parent
    expected_files = [
        "generated_orders_data.parquet",
        "generated_order_items_data.parquet",
        "generated_payments_data.parquet",
        "generated_reviews_data.parquet",
    ]
    # File creation check
    for filename in expected_files:
        file_path = batch_dir / filename
        assert file_path.exists(), f"{filename} was not created"
    # Content validation
    orders = load_generated_data(
        "generated_orders_data.parquet", base_dir=batch_dir
    )
    assert isinstance(orders, list)
    assert len(orders) > 0
    assert "order_id" in orders[0]
