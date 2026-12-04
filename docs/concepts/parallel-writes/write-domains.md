# Write Domains

Operators who run several Firecube jobs on one product learn here what a writer owns while it writes. After this page, you can tell which jobs run side by side.

A write domain is the part of a product that one writer owns while it writes. Firecube records a claim on each write domain in the control plane. The output format decides how large a write domain is.

The figure shows the write domain of each model. Read each column as one model and its owner.

<figure markdown="span">
  ![Firecube parallelism models: pipeline workers, Parquet files, append-Zarr runs for separate products, direct-Zarr slot workers, and staged upload workers.](../../assets/images/firecube-parallelism-models-light.svg#only-light){ width="900" }
  ![Firecube parallelism models: pipeline workers, Parquet files, append-Zarr runs for separate products, direct-Zarr slot workers, and staged upload workers.](../../assets/images/firecube-parallelism-models-dark.svg#only-dark){ width="900" }
  <figcaption markdown="span">Each model owns a different write domain. Pick workers from the output format, not from CPU count alone.</figcaption>
</figure>

## The Claim On A Write Domain

Only one owner holds a write domain at a time. The claim names the domain, the owner and the last heartbeat of the owner. A run releases its claims when it ends. A run that a kill stops cannot release them, so its claims go stale. See [Staleness](../staleness.md).

The example is the claim of an append-Zarr ingest of the example plugin. The run holds the claim while it appends to the group `default`. The listing is the claim file, pretty-printed with `python -m json.tool`:

```json
{
    "product": "quickstart_plugin",
    "domain": "quickstart_plugin:zarr_append:default",
    "owner_id": "quickstart_plugin-host-62132297866c4bd484f3ec8910ff726e:default",
    "claim_path": "file:///tmp/firecube-docs/out/cube.zarr/.firecube/claims/01ffc855d2b45246d3d14e249041a1b9eb60b8d9b62c72e7bce5c3beb193f4ce.json",
    "acquired_at": 1796349113.531764,
    "last_heartbeat_at": 1796349113.531764,
    "heartbeat_interval_s": 30,
    "stale_threshold_s": 120,
    "state": "held",
    "revision": "4cf5f0088c6442aba9360e95b2e3a359",
    "incarnation": "0426209df5aa48e29c9c9bca35c51909"
}
```

The domain has three parts: the product, the kind of domain and its name. Here the kind is `zarr_append` and the name is the Zarr group `default`.

## Domains By Plugin Class

The plugin class sets the kind of write domain. The table lists the domain of each class and the jobs that can run beside each other.

| Plugin class | Write domain | Kind in a claim | Jobs that run side by side |
|---|---|---|---|
| [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] | One output file path | `parquet_path` | Pipeline workers of one run. Firecube refuses a second run until the first ends. |
| [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] | One Zarr group | `zarr_append` | Pipeline workers prepare batches. Appends to a group run in sequence. Firecube refuses a second run of the product. |
| [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] | One slot, `<group>:slot=<index>`, or the schema of a group, `<group>:schema` | `zarr_region` | Slot workers with disjoint ranges, if the plugin opts in. |

A stored unit is a chunk, or a shard when the array uses shards. See [Stored Units](stored-units.md).

## Source Files And Write Domains

Splitting the source files by date does not split the write domain. Two append-Zarr jobs on one Zarr group share the group metadata. Run concurrent append-Zarr jobs only against separate products.

## Staged Upload

Staged upload is a separate phase. It starts after the staged pipeline writes end.

!!! note "Limits"
    Firecube fails closed when it cannot prove that parallel writes are safe. The domain that a writer owns is not the rule that admits a run. Firecube admits runs per product. See [Concurrent Runs](concurrent-runs.md).

## What's Next

- **Next concept:** [Concurrent Runs](concurrent-runs.md) states which runs Firecube admits beside an unfinished run.
- **Next concept:** [Slots](slots.md) explains how a slot range maps to the domain of a [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] writer.
- **Task:** [Plan Slot Ranges](../../operations/parallel-writes/plan-slot-ranges.md) plans one range for each worker.
- **Task:** [Tune Performance](../../operations/tune-performance/measure-a-slow-run.md) chooses the number of workers.
- **Reference:** [`EngineConfig`][firecube.plugin_sdk.EngineConfig] lists the defaults of the worker options.
