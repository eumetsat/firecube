# Zarr Metadata Revision

This reference covers the types that a plugin imports from
`firecube.sdk` to declare a Zarr metadata revision. A Zarr metadata revision
reads a `StoreView` and returns a `ZarrMetadataPlan`. To write one, follow
[Write A Zarr Metadata Revision](../guides/plugins/write-a-zarr-metadata-revision.md).

{{ render_api_summary("firecube.sdk", [
    "ZarrMetadataRevision",
    "StoreView",
    "AttributePatch",
    "ZarrMetadataPlan",
    "ReleaseRecord",
    "NodeView",
    "ABSENT",
]) }}

## Metadata Revision Contract

::: firecube.sdk.ZarrMetadataRevision

## Plan Types

::: firecube.sdk.AttributePatch

::: firecube.sdk.ZarrMetadataPlan

## Store View

::: firecube.sdk.StoreView

::: firecube.sdk.NodeView

::: firecube.sdk.ABSENT

::: firecube.sdk.ReleaseRecord

## See Also

- [Write A Zarr Metadata Revision](../guides/plugins/write-a-zarr-metadata-revision.md)
- [Change Zarr Metadata](../operations/maintenance/zarr-metadata.md): apply a
  Zarr metadata revision
- [Control-Plane Spec](control-plane-spec.md): the journal that a run of a
  Zarr metadata revision writes
