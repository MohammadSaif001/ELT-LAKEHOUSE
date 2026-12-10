# Utility scripts

This package contains thin compatibility entry points for operations already
available through the `elt` CLI.

## Gold dbt compatibility command

`run_gold_dbt.py` delegates to `elt_lakehouse.spark.jobs.gold_job.main`:

```bash
uv run python -m elt_lakehouse.scripts.run_gold_dbt
```

For normal orchestration, prefer `uv run elt --gold`. Keep reusable stage logic
in its owning package rather than adding it to a script.
