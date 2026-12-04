# The Resolved Index

Plugin authors and operators who meet the resolved-index record of a Zarr product learn here what the record is. After this page, you can say which commands write it and why a changed declaration is refused.

A plugin that supports parallel writes declares an index in its [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec] method. The index says which groups the product has and how long each axis is. Firecube resolves the declaration and stores the result as the resolved-index record.

<figure markdown="span">
  ![A plugin declares an index. Firecube resolves it and writes the record index/current.json, which is the authority. Firecube mirrors the identity hash and a copy of the index on the root attributes. Later runs compare the hash of the plugin with the record and refuse a difference.](../../../assets/images/firecube-resolved-index-light.svg#only-light){ width="860" }
  ![A plugin declares an index. Firecube resolves it and writes the record index/current.json, which is the authority. Firecube mirrors the identity hash and a copy of the index on the root attributes. Later runs compare the hash of the plugin with the record and refuse a difference.](../../../assets/images/firecube-resolved-index-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The record is the authority. The root attributes are a mirror of it.</figcaption>
</figure>

## The Record

The record lives in the file `.firecube/index/current.json`. It holds the schema version, the time of the write, the run that wrote it and the index. It also holds the `identity_hash`, a hash of the resolved [`IndexSpec`][firecube.plugin_sdk.IndexSpec].

Firecube mirrors the hash on the root attributes of the Zarr store. The attribute `firecube_resolved_index_identity_hash` holds the hash. The attribute `firecube_resolved_index` holds a copy of the index.

The file below belongs to a store that `firecube zarr preallocate` created. The plugin declares one group of 1000 slots:

```json
{
    "identity_hash": "81b87699c4d6c5e1b853ef8a7b8d2a294f919e05f9ce597657d77a32e164322a",
    "index": {
        "groups": {
            "data": {
                "kind": "regular_time",
                "params": {
                    "cadence_s": 1,
                    "epoch": "2024-01-01T00:00:00Z",
                    "mode": "exact"
                },
                "size": 1000
            }
        },
        "name": "direct_zarr_capable_fixture_v2",
        "schema_version": "v1"
    },
    "recorded_at": "2026-12-03T23:46:04.840915Z",
    "recorded_by_run_id": "preallocate:c0fb1543ba0e4659",
    "schema_version": "v1"
}
```

## Which Commands Write The Record

Three commands write the record:

- `firecube ingest` writes it at startup, for a plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. If the extent of a group is unknown, the command skips the full record and verifies each bounded group on its own.
- `firecube zarr preallocate` writes it before it creates the arrays. If the plugin declares both bounded and unbounded groups, the command writes no record.
- `firecube zarr index rebuild` writes it from the declaration of a plugin.

`firecube adopt` writes no record. On an adopted store, `firecube zarr index show` exits 1 and prints `No index record found` until one of the three commands runs.

## Comparison With The Plugin

Slot positions follow the index. Every later run reads the record back. If the declared index gives another hash, the run refuses to write. The message reads `plugin declares incompatible resolved index` and lists each differing field. `firecube zarr slots` warns and writes no data.

Every worker of a parallel write must declare the same index. [How Parallel Writes Stay Safe](../../parallel-writes/index.md) explains the model.

!!! note "Limits"
    A rebuild trusts the plugin when the store holds neither the record nor the attributes. A wrong declaration then becomes the identity of the product. [Recover A Missing Record With A Root Hash](../../../operations/zarr/resolved-index/recover-a-missing-record-with-a-root-hash.md) shows the recovery that avoids this.

## What's Next

- **Task:** [Show The Resolved Index](../../../operations/zarr/resolved-index/show.md) prints the record.
- **Task:** [Verify The Resolved Index](../../../operations/zarr/resolved-index/verify.md) compares the record with the attributes and the plugin.
- **Task:** [Rebuild The Resolved Index](../../../operations/zarr/resolved-index/rebuild.md) writes the record again.
- **Next concept:** [How Parallel Writes Stay Safe](../../parallel-writes/index.md) explains why every worker needs the same index.
- **Reference:** [Index Specification Reference](../../../reference/index-specification.md) lists the types of [`IndexSpec`][firecube.plugin_sdk.IndexSpec] and [`ResolvedIndexRecord`][firecube.plugin_sdk.ResolvedIndexRecord].
