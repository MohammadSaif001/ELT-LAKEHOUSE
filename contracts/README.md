# Data contracts

The JSON schemas in this directory define the expected fields and types for the
eight Olist-style datasets. Silver uses them to cast and validate incoming
Bronze records; Bronze ingests the generated Parquet files into Delta.

| Dataset | Contract |
| --- | --- |
| Customers | `customer_schema.json` |
| Geolocation | `geolocation_schema.json` |
| Order items | `order_item_schema.json` |
| Orders | `order_schema.json` |
| Payments | `payment_schema.json` |
| Products | `products_schema.json` |
| Reviews | `review_schema.json` |
| Sellers | `seller_schema.json` |

Shared contract loading and validation helpers are in
[`schema_utils.py`](../src/elt_lakehouse/contracts/schema_utils.py). Contract
filenames are referenced by [`metadata/entities.yaml`](../metadata/entities.yaml).

## Updating a contract

- Keep entity IDs aligned with the metadata manifest.
- Treat field names, types, and nullability as pipeline interfaces. Update
  consumers and tests when changing them.
- Keep stage paths and handler configuration in metadata, not in the schemas.
- Run the focused data-quality tests after changes:

  ```bash
  uv run pytest tests/data_quality
  ```
