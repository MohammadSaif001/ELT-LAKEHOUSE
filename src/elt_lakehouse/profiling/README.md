# Dataset profiling

Profiling reads the downloaded Olist source data and writes summary JSON files
used to configure synthetic data generation. `common.py` provides shared input
loading and profile persistence; entity modules profile customers, locations,
sellers, products, orders, order items, payments, and reviews.

## Generate profiles

The `--init-data` action downloads the source dataset when needed and builds
the profiles:

```bash
uv run elt --init-data
```

Raw input and profile files are local generated artifacts. Regenerate profiles
after changing the source data or profile logic, before rebuilding pools and
datasets.
