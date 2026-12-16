# Build A Custom Pipeline Plugin

## Goal

Implement the lower-level batch contract when none of the three template
classes can represent the product. A direct `BaseIngestor` subclass owns batch
processing, output writes, coordination, and result construction.

This is an advanced extension point, not a more flexible default. Recheck the
[Plugin Development Overview](index.md) before choosing it.

## Before You Start

This guide covers a prerequisite check that the Generic template guides do
not, because a direct `BaseIngestor` subclass owns output writing itself
instead of delegating it to a runtime-managed writer.

Use this path only when the plugin already has a supported writer abstraction
for its output. Firecube does not expose a general, typed
storage-writer protocol for custom pipelines. A new custom pipeline therefore
cannot implement output writing entirely through stable public Firecube storage
APIs.

Do not work around that gap with imports from Firecube's internal storage
modules. If `GenericZarrIngestor`, `GenericParquetIngestor`, or
`DirectZarrIngestor` can represent the product, use that template and its
runtime-managed writer instead.

Optional processing extensions do not require a custom pipeline. For example,
the gridding functions work with the generic Zarr and Parquet templates. See
[Plugin Extensions](extensions.md) before choosing `BaseIngestor` only to add
reusable processing behavior.

## Implement The Batch Boundary

Follow [Create A Plugin](create-a-plugin.md), select `base`, then
[install the plugin](install-a-plugin.md). Implement the generated
`write_product_item` writer that `_process_batch` calls. The example below
copies each granule into a local target directory; swap its body for the
product's real writer:

```python
import shutil
from pathlib import Path
from typing import ClassVar

from firecube.plugin_sdk import (
    BaseIngestor,
    OutputPaths,
    PipelineBatch,
    PipelineResult,
    PluginContext,
    local_path_from_target,
    register_ingestor,
)


def write_product_item(source: Path, target_dir: Path) -> Path:
    """The plugin's own writer. This example copies one granule verbatim."""
    target_dir.mkdir(parents=True, exist_ok=True)
    return Path(shutil.copy2(source, target_dir / source.name))


@register_ingestor("my_plugin")
class MyPlugin(BaseIngestor):
    PRODUCT_NAME: ClassVar[str] = "my_product"

    def _process_batch(
        self,
        batch: PipelineBatch,
        ctx: PluginContext,
    ) -> PipelineResult:
        target_dir = local_path_from_target(ctx.target or "")
        for item in batch.items:
            write_product_item(ctx.materialize(item), target_dir)
        return PipelineResult(batch=batch, outputs=OutputPaths(primary=target_dir))
```

The implementation must write the batch through the plugin's supported writer
and return a `PipelineResult`. It also owns any coordination needed when more
than one worker can touch the same output domain. The raw base class does not
add the Zarr or Parquet templates' write claims around `_process_batch`.

Construct successful result paths with
`PipelineResult(outputs=OutputPaths(primary=...))`. The removed
`output_path=` constructor argument is not accepted. Use only the declared
fields of `ResultMetrics` when the plugin reports batch metrics.

See the
[Hooks & Lifecycle](../../reference/hooks.md) for the
exact result types and base-class members.

## Use Lifecycle Mixins Deliberately

This guide states the lifecycle-mixin rule explicitly, unlike the Generic
template guides. A custom `_process_batch()` owns its own batch boundary, and
no template wraps mixin hooks around it.

A custom `_process_batch()` owns its resource boundary. Firecube does not wrap
the [`batch_setup`][firecube.plugin_sdk.BaseIngestor.batch_setup] and
[`batch_teardown`][firecube.plugin_sdk.BaseIngestor.batch_teardown] hooks around
that method. If a base class or mixin of the plugin defines these hooks, call
them explicitly and keep teardown in a `finally` block. A mixin manages processing state only. It does
not provide an output writer or write coordination.

See [Plugin Extensions](extensions.md#custom-pipeline-lifecycle) for the call
shape and compatibility limits.

For temporary readers, use
[Manage Temporary Readers](extensions.md#manage-temporary-readers).
A custom pipeline owns its cleanup boundary, including resources acquired before
setup fails. The engine does not automatically manage a `BatchResourceRegistry`.

## Verify

After implementing the writer, run one representative batch with the output
format and write mode that the writer supports. A custom Zarr command has this
shape:

```bash
firecube ingest my_plugin \
  --input-data "file://$PWD/path/to/input" \
  --target file:///tmp/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct
```

Verify the persisted artifact and its recorded output path, then repeat the
same input. When several workers can touch one output domain, also verify
conflict handling, partial-write cleanup, and recovery before deployment.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Choosing `BaseIngestor` for a standard Zarr or Parquet product | Use the matching template and its smaller hook. |
| Importing a concrete Firecube storage session | Use a plugin-owned supported writer until Firecube exposes a stable public contract. |
| Using `output_path=` | Use `outputs=OutputPaths(primary=...)`. |
| Assuming template write claims apply | Implement coordination appropriate to the custom output. |

## Next Steps

- **[How A Plugin Runs](../../concepts/plugin-model.md)** — see the order in which Firecube calls the hooks
- **[Plugin Extensions](extensions.md)** — add gridding capabilities
- **[Hooks & Lifecycle](../../reference/hooks.md)** — look up the batch and result contract
- **[Package And Register A Plugin](contract.md)** — verify the distribution entry point
- **[Install Your Plugin](install-a-plugin.md)** — verify discovery in the Firecube environment
