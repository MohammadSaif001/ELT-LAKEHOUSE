# Gold dbt project

This dbt project builds the Gold star schema from registered Silver Delta
tables. Models are written under `storage/gold/` and are designed for the
PostgreSQL publishing stage.

## Run the Gold build

Run from the repository root after Bronze and Silver have completed:

```bash
uv run elt --gold
```

To run the complete pipeline, including PostgreSQL publishing, use
`uv run elt --all`. The Gold job registers the Silver tables and creates a
temporary dbt profile; no permanent local profile is required.

The compatibility entry point runs the same Gold job:

```bash
uv run python -m elt_lakehouse.scripts.run_gold_dbt
```

## Project layout

| Path | Contents |
| --- | --- |
| `models/` | Staging, dimensions, facts, and model metadata |
| `tests/` | dbt data-quality, relationship, uniqueness, and reconciliation tests |
| `macros/` | Reusable SQL macros |
| `target/`, `logs/` | Generated dbt artifacts; do not edit manually |

Model grains, keys, and source relationships are documented in the
[Gold catalog](../docs/catalog.md).
