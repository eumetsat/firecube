# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The catalog commands of an open product: build the Intake catalog document.

The call returns the catalog as a dict. Writing it to a file stays with the caller.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from firecube._api._plugin import build_plugin, resolve_plugin
from firecube.core.errors import ConfigurationError
from firecube.core.intake import (
    build_catalog_source_specs,
    build_intake_catalog,
    discover_catalog_groups,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.ingestor.contracts.interfaces import Ingestor


class NoCatalogableGroupsError(ConfigurationError):
    """The store holds no group the plugin can catalog."""

    no_catalogable_groups = True


class ProductCatalog:
    """The catalog commands of one open product.

    Reach it as `product.catalog`; do not construct it yourself. After the block of
    `open_product` ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def intake(
        self,
        plugin: type[Ingestor] | str,
        *,
        collection_id: str,
        include_storage_options: bool = True,
    ) -> dict[str, Any]:
        """Build the Intake catalog of the product, with the groups the plugin annotates.

        The call reads the store and writes nothing. The plugin names each group.

        Args:
            plugin: The plugin, as its class or its registered name.
            collection_id: The collection id of the catalog.
            include_storage_options: Add `storage_options` with `FIRECUBE_*` placeholders.

        Returns:
            The catalog document, ready to dump as YAML.

        Raises:
            TypeError: `plugin` is neither a class nor a string.
            ValueError: No plugin is registered under the name `plugin`.
            NoCatalogableGroupsError: The store holds no catalogable group for the plugin.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                catalog = product.catalog.intake("my_plugin", collection_id="my-collection")
                print(sorted(catalog))
            ```

            Write the catalog of a local product to a YAML file:

            ```python
            # Example: write-catalog
            import pathlib

            import firecube
            import yaml

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            output = pathlib.Path.cwd() / "catalogs" / "quickstart_plugin.yaml"
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                catalog = product.catalog.intake(
                    "quickstart_plugin", collection_id="quickstart_plugin", include_storage_options=False
                )
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(yaml.safe_dump(catalog, sort_keys=False), encoding="utf-8")
            print(output)
            ```

            ```text
            /tmp/firecube-docs/catalogs/quickstart_plugin.yaml
            ```
        """
        self._product._require_open()
        product = self._product
        plugin_name, plugin_cls = resolve_plugin(plugin)
        store_uri = product.identity.product_uri.to_str()
        session = product.session

        ingestor = build_plugin(product, plugin_cls, with_control_plane=False)
        groups = discover_catalog_groups(store_uri, storage_session=session)
        source_specs = build_catalog_source_specs(
            plugin_name=plugin_name,
            product=store_uri,
            store_uri=store_uri,
            groups=groups,
            group_info_resolver=getattr(ingestor, "catalog_group_info", None),
            storage_session=session,
        )
        if not source_specs:
            raise NoCatalogableGroupsError(
                f"No catalogable dataset groups found for plugin '{plugin_name}' "
                f"under product '{store_uri}'."
            )
        return build_intake_catalog(
            catalog_name=plugin_name,
            catalog_description=f"Firecube product '{store_uri}' for plugin '{plugin_name}'.",
            collection_id=collection_id,
            store_uri=store_uri,
            sources=source_specs,
            include_storage_options=include_storage_options,
            anonymous=session.binding.driver.anonymous,
            custom_endpoint=session.binding.driver.endpoint_url is not None,
        )
