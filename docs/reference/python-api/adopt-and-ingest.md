# Python API: Adopt And Ingest

This page holds the adopt and ingest commands of a product.

## Adopt

See [`Product.adopt`][firecube.Product.adopt].

::: firecube.AdoptionResult

## Ingest

See [`Product.ingest`][firecube.Product.ingest].

Each definition type and the function `discover` has one entry, on the page that serves plugin authors:

- [`TimeAxis`](../index-specification.md#firecube.plugin_sdk.TimeAxis), [`AxisSpec`](../index-specification.md#firecube.plugin_sdk.AxisSpec) and [`IndexSpec`](../index-specification.md#firecube.plugin_sdk.IndexSpec).
- [`IntegerAxis`](../index-specification.md#firecube.plugin_sdk.IntegerAxis), [`IrregularTimeAxis`](../index-specification.md#firecube.plugin_sdk.IrregularTimeAxis) and [`RegularTimeAxis`](../index-specification.md#firecube.plugin_sdk.RegularTimeAxis).
- [`ZarrGroupSpec`](../templates.md#firecube.plugin_sdk.ZarrGroupSpec) and [`ZarrArraySpec`](../templates.md#firecube.plugin_sdk.ZarrArraySpec).
- [`discover`](../core-utilities.md#firecube.plugin_sdk.discover), [`DiscoveryRequest`](../core-utilities.md#firecube.plugin_sdk.DiscoveryRequest) and [`SourceItem`](../core-utilities.md#firecube.plugin_sdk.SourceItem).
- [`IngestResult`](../context.md#firecube.plugin_sdk.IngestResult), the result type of `ingest`.
