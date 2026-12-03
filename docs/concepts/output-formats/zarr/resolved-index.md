# The Resolved Index

This page is for plugin authors and operators who meet the resolved-index record of a Zarr product. After it, you know what the record is, which commands write it and what `verify` and `rebuild` do with it.

## The Record

A plugin that supports parallel writes declares an index in its `index_spec()` method. The index says which groups the product has and how long each axis is. Firecube resolves the declaration and stores the result as the resolved-index record.

The record lives in the file `.firecube/index/current.json`. It holds the schema version, the time of the write, the run that wrote it and the index. It also holds the `identity_hash`, a hash of the resolved `IndexSpec`.

Firecube mirrors the hash on the root attributes of the Zarr store. The attribute `firecube_resolved_index_identity_hash` holds the hash. The attribute `firecube_resolved_index` holds a copy of the index.

The record is the authority. The root attributes are a mirror of it.

### Example: The Record Of A Preallocated Store

The example reads the record of a store that `firecube zarr preallocate` created. The test plugin `direct_zarr_capable_test_plugin` declares one group of 1000 slots. The command takes only the target:

```bash
firecube zarr index show --target file:///data/products/p.zarr
```

The command exits with status 0. Its output lists the fields of the index:

```text
schema_version: v1
recorded_at: 2026-12-03T13:28:16.116361Z
recorded_by_run_id: preallocate:70c4b7e592d44226
identity_hash: 81b87699c4d6c5e1b853ef8a7b8d2a294f919e05f9ce597657d77a32e164322a
groups:
  group kind size
  data regular_time 1000
```

## Which Commands Write The Record

Three commands write the record:

- `firecube ingest` writes it at startup, for a plugin that declares `index_spec()`.
- `firecube zarr preallocate` writes it before it creates the arrays.
- `firecube zarr index rebuild` writes it from the declaration of a plugin.

`firecube adopt` writes no record. A store that you adopted has no record until one of the three commands runs. `firecube zarr index show` then exits 1 and prints `No index record found`.

If a group has no fixed extent, `ingest` and `preallocate` write no record. `ingest` then verifies each group with a fixed extent against its own hash.

## Protection Against Schema Drift

The record protects the product from silent schema drift. Slot positions follow the index. A changed declaration would move the slots and disagree with the data on disk.

Every later run reads the record back. If the declared index gives another hash, the run refuses to write. The message reads `plugin declares incompatible resolved index`. `firecube zarr slots` warns instead of refusing, because it writes no data.

Parallel writes depend on this agreement. Every worker must place a slot at the same position, so every worker must declare the same index. [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains the model.

## Comparisons Of Verify

`firecube zarr index verify` makes up to three comparisons. Each comparison has its own failure:

- It reads the record. A record that is missing, unreadable or in the legacy format fails.
- It compares the record with the mirror on the root attributes. A difference is attrs drift.
- With `--plugin`, it compares the record with the hash that the plugin declares. A difference is index drift.

The command writes nothing. A root attribute that is not mirrored yet is not drift. A rebuild or the next write of the record mirrors it again.

## Rebuild Behaviour

`firecube zarr index rebuild` loads the plugin, resolves its declaration and compares the result with what the store holds. The command writes what is missing. It keeps a record that matches the declaration. It refuses when the store holds a record with another hash, or an attribute hash with no matching record. [Rebuild The Resolved Index](../../../operations/zarr/resolved-index/rebuild.md) and [the control-plane specification](../../../reference/control-plane-spec.md#precedence-rules) give the outcome for each case.

Every rebuild that does not refuse records one `rebuild` run and one ledger entry. Only the record stays unchanged when the hashes match.

Rebuild trusts the plugin when the store holds neither the record nor the attributes. The store holds nothing to compare with the declaration. A wrong declaration becomes the identity of the product. The recovery without a backup works around this with a hash that you save before the recovery.

## The Legacy Format

Firecube v0.1.4.post1 and earlier wrote a legacy slot-index record, `.firecube/slot_index/current.json`. A store with only that record has no resolved-index record. `verify` reports it, and `ingest` and `preallocate` refuse it. `rebuild` writes the current record. If the legacy hash on the root attributes differs from the declared one, `rebuild` refuses.

## Next Steps

- **Task:** [Adopt And Index](../../../operations/zarr/adopt-and-index.md) shows the commands that read, verify and rebuild the record.
- **Task:** [Declare The Schema And Index](../../../guides/plugins/direct-zarr.md) shows how to declare an `IndexSpec` in a plugin.
- **Next concept:** [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains why every worker needs the same index.
- **Next concept:** [Product Label](../../product-label.md) explains the other record that a store keeps once.
- **Reference:** [Index Specification Reference](../../../reference/index-specification.md) lists the types of `IndexSpec` and `ResolvedIndexRecord`.
