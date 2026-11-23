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

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click

from firecube.cli._ctx import get_config, get_storage_config
from firecube.cli._uri_policy import parse_and_validate_uri
from firecube.core.config import StorageConfig
from firecube.core.product.identity import ProductIdentity
from firecube.core.runtime import identity_from_storage_config
from firecube.operations import ProductRecords, StorageDriverConfig, StorageUri, open_product

log = logging.getLogger("firecube.cli")

# The path under the base URI that the scanning binding opens; it names no product.
_SCAN_LABEL = "__firecube_controlplane__"


@dataclass(frozen=True, eq=False)
class BoundProduct:
    """The control plane of one product store.

    Attributes:
        manager: The `product.manager` of the open product.
        label: The product label the store records.
        uri: The URI of the store.
        records: The read view of the store's control-plane records.
    """

    manager: Any
    label: str
    uri: StorageUri

    @property
    def records(self) -> ProductRecords:
        """The read view over this binding's manager and label."""
        return ProductRecords(self)


def require_one_scope(target: str | None, all_products: bool) -> None:
    """Refuse a call that passes both or neither of `--target` and `--all-products`."""
    if bool(target) == all_products:
        raise click.UsageError("Provide exactly one of --target or --all-products.")


def scoped_products(
    ctx: click.Context,
    workspace: Path | None,
    target: str | None,
    all_products: bool,
    *,
    product_filesystem: bool = False,
) -> list[BoundProduct]:
    """Bind the product at `target`, or with `all_products` every product under the base URI.

    The `workspace` and `product_filesystem` arguments are accepted and ignored: a product's
    control plane has no workspace and always deletes through the product filesystem.

    Raises:
        click.UsageError: Both or neither of `--target` and `--all-products` are given.
    """
    require_one_scope(target, all_products)
    if target:
        return [target_product(ctx, workspace, target, product_filesystem=product_filesystem)]
    return scan_products(ctx, workspace, product_filesystem=product_filesystem)


def target_product(
    ctx: click.Context, workspace: Path | None, target: str, *, product_filesystem: bool = False
) -> BoundProduct:
    """Bind the control plane of the product at `target`, under the label the store records.

    The [storage] configuration supplies driver settings only, never a base URI. The product
    stays open until the command ends. `workspace` and `product_filesystem` are ignored.

    Raises:
        click.BadParameter: `target` is not an admitted product URI.
        ProductLabelMissingError: The store records no product label.
    """
    uri = parse_and_validate_uri(target, param_hint="--target")
    driver = StorageDriverConfig.from_storage_config_or_default(_optional_storage_config(ctx))
    product = ctx.with_resource(open_product(uri, format="zarr", driver=driver))
    log.debug("Chunks using product URI target (product_uri=%s)", uri.to_str())
    return BoundProduct(manager=product.manager, label=product.label, uri=uri)


def scan_products(
    ctx: click.Context, workspace: Path | None, *, product_filesystem: bool = False
) -> list[BoundProduct]:
    """Bind the control plane of each product store under the [storage] base URI.

    Prints the base URI to stderr before any storage call. Binds each store by its own
    URI and label; skips a store that records no label, with a stderr line.

    Raises:
        click.UsageError: No [storage] configuration names a base URI.
    """
    storage_config = _optional_storage_config(ctx)
    base = _base_uri_from_storage_config(storage_config) if storage_config is not None else None
    if storage_config is None or base is None:
        raise click.UsageError(
            "--all-products scans the base URI of the [storage] configuration, and none is "
            "set. Define [storage] in config.toml, or pass --target."
        )
    base_uri = _storage_uri_from_base(base.to_str())
    click.echo(f"[chunks] scanning base {base_uri.to_str()}", err=True)
    driver = StorageDriverConfig.from_storage_config_or_default(storage_config)
    # The scan root names no product, so no label is expected of whatever is stored there.
    scan_root = ctx.with_resource(
        open_product(base_uri.join(_SCAN_LABEL), format="zarr", driver=driver, require_label=False)
    )
    products: list[BoundProduct] = []
    for uri, label in scan_root.manager.discover_products():
        if label is None:
            click.echo(f"[chunks] skipping {uri.to_str()}: it records no product label", err=True)
            continue
        store = ProductIdentity.from_uri(uri, format="zarr", product_name=label)
        manager = _bound_manager(ctx, store, driver)
        products.append(BoundProduct(manager=manager, label=label, uri=uri))
    return products


def _optional_storage_config(ctx: click.Context) -> StorageConfig | None:
    """Return the [storage] configuration when the config file or the environment sets one."""
    if get_config(ctx).get("storage") or os.environ.get("FIRECUBE_STORAGE_TYPE"):
        return get_storage_config(ctx, set_global=False)
    return None


def _bound_manager(
    ctx: click.Context, identity: ProductIdentity, driver: StorageDriverConfig
) -> Any:
    """Return the control plane of the product at `identity`, open until the command ends.

    Raises:
        ProductLabelMismatchError: The store records a label other than `identity`'s.
    """
    product = ctx.with_resource(
        open_product(
            identity.product_uri,
            format=identity.format,
            driver=driver,
            product_name=identity.product_name,
            require_label=False,
        )
    )
    return product.manager


def _storage_uri_from_base(raw: str) -> StorageUri:
    """Parse the base URI of the [storage] configuration; refuse a bare path."""
    if "://" not in raw:
        raise click.UsageError(
            "Product target must resolve to a full URI like 's3://bucket/path' or "
            f"'file:///abs/path'. Bare paths are no longer supported. Got: {raw!r}"
        )
    return StorageUri.parse(raw)


def _base_uri_from_storage_config(storage_config: StorageConfig) -> StorageUri | None:
    """Return the base URI the [storage] configuration names, or `None` when it names none."""
    identity = identity_from_storage_config(storage_config)
    return identity.product_uri if identity is not None else None
