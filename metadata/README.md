# Entity metadata

[`entities.yaml`](entities.yaml) is a reference manifest describing the local
Bronze and Silver entities, contracts, paths, and handler names. It is not
currently loaded by the runtime; entity dispatch is implemented in the job and
ingestion modules.

## What the manifest defines

- Canonical entity IDs and JSON contract references.
- Enabled stages, deduplication policies, and allowlisted handler names.
- Bronze and Silver source/target paths.
- Referential-integrity relationships and quarantine destinations.

## Safe editing rules

1. Keep entity IDs aligned with Silver processors (for example, `geolocation`
   and `order_items`).
2. Keep field names, types, and nullability in `contracts/*.json`; reference
   the contract from metadata rather than duplicating its schema.
3. Use only `drop_duplicates` or `none` for
   `deduplication.policy`. Spark `dropDuplicates` does not mean “keep latest”.
4. Handler names must be registered in the corresponding job's allowlist;
   metadata cannot import arbitrary code.
5. Keep Bronze paths under `storage/generated/` and `storage/bronze/`, Silver
   paths under `storage/bronze/` and `storage/silver/`, and quarantine paths
   under `storage/silver/quarantine/`.
6. Treat `version` as the manifest format version. Update loader/version
   handling together when changing the structure.

The manifest is documentation/configuration context, not a runtime validation
boundary. Checkpoints, pipeline state, and watermarks are mutable runtime data
and do not belong in this manifest.
