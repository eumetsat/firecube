# Upgrade A Zarr v2 Store To v3

Operators use this page to convert a Zarr v2 store to a Zarr v3 product in place with `firecube zarr upgrade`. After it, the Firecube data writers accept the result.

## Command Behaviour

The command writes metadata documents only. It never moves or rewrites a chunk. To change the chunk layout, use `firecube zarr rechunk` instead.

The command runs these steps, in this order:

1. It takes the exclusive maintenance claim and a snapshot of the metadata.
2. It builds one `zarr.json` for each v2 node from the v2 documents.
3. If the store has a root `.zmetadata`, it builds the consolidated image of the root `zarr.json` from it.
4. It writes a journal of the plan, then writes the `zarr.json` documents.
5. It compares the v2 view of the store with the v3 view. The comparison is bit for bit and reads the chunk values through both views.
6. It deletes every v2 document. The root documents go last.
7. It records the run as complete. It takes no second snapshot.

If the comparison finds a difference, the command deletes the v3 documents it wrote. See [Why The Upgrade Compares Before It Deletes](../../../concepts/zarr-products/v2-to-v3.md#why-the-upgrade-compares-before-it-deletes) and [Kept Chunks And Metadata Revisions](../../../concepts/zarr-products/v2-to-v3.md#kept-chunks-and-metadata-revisions) for the reasons.

## When To Use The Command

Use the command when you hold a Zarr v2 store and want a Firecube data writer to write to it. The store can be one that Firecube did not write. It can also be a v2 store that you want to write to again.

## Data Writer Refusals

Every data writer refuses a store that holds v2 documents. This applies to a v2 store and to a store that holds both formats. The refusal exits 2 and comes before any write. The message names `firecube zarr upgrade`. These commands are data writers:

- `firecube ingest`, also with `--dry-run`
- `firecube zarr preallocate` and `firecube zarr slots`
- `firecube zarr multires` and `firecube zarr consolidate-time-coord`

Example for `firecube ingest` on a v2 store:

```text
Error: The Zarr store file:///data/products/MY_PRODUCT.zarr holds Zarr v2 metadata, for example .zgroup, and this command writes Zarr v3 stores only. Upgrade the store with firecube zarr upgrade first; it also finishes an upgrade that stopped part way.
```

The message for a store that holds both formats is in [Resume An Interrupted Upgrade](resume.md#resume-after-an-interrupt).

The commands `firecube adopt`, `firecube release create` and `firecube snapshot take` still work on a v2 store. A refusal does not stop a writer that already runs. Stop every writer of the product before the upgrade and until it finishes.

## Actions

| Action | Command | Page |
|---|---|---|
| Preview, run and check the upgrade | `firecube zarr upgrade` | [Run The Upgrade](run.md) |
| Finish an upgrade that stopped | `firecube zarr upgrade` | [Resume An Interrupted Upgrade](resume.md) |

## Next Steps

- **Next task:** [Run The Upgrade](run.md): preview, run and check the upgrade of one store
- **Concept:** [Zarr v2 To v3 Migration](../../../concepts/zarr-products/v2-to-v3.md): the reasons behind the rules above
- **Task:** [Adopt A Foreign Store](../adopt-a-foreign-store.md): record the label that the upgrade needs
- **Task:** [Zarr Products](../index.md): choose the command for a finished Zarr product
