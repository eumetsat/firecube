# Zarr Metadata Revision

This reference covers the types that a plugin imports from
`firecube.plugin_sdk` to declare a Zarr metadata revision. A Zarr metadata revision
reads a `StoreView` and returns a `ZarrMetadataPlan`. To write one, follow
[Write A Zarr Metadata Revision](../guides/plugins/write-a-zarr-metadata-revision.md).

{{ render_api_summary("firecube.plugin_sdk", [
    "ZarrMetadataRevision",
    "StoreView",
    "AttributePatch",
    "ZarrMetadataPlan",
    "ReleaseRecord",
    "NodeView",
    "ABSENT",
]) }}

## Metadata Revision Contract

::: firecube.plugin_sdk.ZarrMetadataRevision

## Plan Types

::: firecube.plugin_sdk.AttributePatch

::: firecube.plugin_sdk.ZarrMetadataPlan

## Store View

::: firecube.plugin_sdk.StoreView

::: firecube.plugin_sdk.NodeView

::: firecube.plugin_sdk.ABSENT

::: firecube.plugin_sdk.ReleaseRecord

## See Also

- [Write A Zarr Metadata Revision](../guides/plugins/write-a-zarr-metadata-revision.md)
- [Apply A Plugin Metadata Revision](../operations/zarr/apply-a-metadata-revision.md):
  apply a Zarr metadata revision
- [Control-Plane Spec](control-plane-spec.md): the journal that a run of a
  Zarr metadata revision writes
