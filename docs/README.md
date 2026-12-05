# Project documentation

This directory holds architecture, data-model, and operational documentation
that complements the root [README](../README.md).

## Browse the docs

| Location | Contents |
| --- | --- |
| [`architecture/`](architecture/) | System and data-flow diagrams |
| [`adr/`](adr/) | Decisions and rationale for major technology choices |
| [`lineage/`](lineage/) | Source-to-target lineage |
| [`plans/`](plans/) | Scoped design and implementation plans |
| [`runbooks/`](runbooks/) | Operational and recovery procedures |
| [`catalog.md`](catalog.md) | Gold model grains, keys, sources, and columns |

The [execution-tracking design guide](../visual/ELT-Execution-Tracking.md)
describes the proposed lifecycle and schema. The current local implementation
is documented in
[`src/elt_lakehouse/tracking/README.md`](../src/elt_lakehouse/tracking/README.md).

Update the relevant architecture decision record or runbook when a code change
alters a system dependency, operational procedure, or data contract.
