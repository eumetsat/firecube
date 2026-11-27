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

"""The product handle with its ingest and maintenance methods, and the function that opens it."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, cast

from firecube._product.archive import ProductArchive
from firecube._product.ingest import _IngestMethod
from firecube._product.release import ProductRelease
from firecube._product.snapshot import ProductSnapshot
from firecube._product.zarr import ProductZarr
from firecube.core.product import open as _core_open
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.session import StorageSession
from firecube.maintenance.zarr.metadata import adopt_product, list_applied_zarr_metadata_revisions

if TYPE_CHECKING:
    from firecube.core.product.records import RevisionsReader
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri
    from firecube.maintenance.zarr.metadata import AdoptionResult, ZarrMetadataRevisionRun


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class Product(_IngestMethod, _core_open.Product):
    """An open product store, with its ingest and maintenance commands as methods.

    `open_product` builds it; do not construct it yourself. `ingest` runs a plugin
    into the store. The families mirror the command tree: `archive`, `release`,
    `snapshot` and `zarr`. `records` reads the control-plane records.
    """

    __slots__ = ("_named",)

    def __init__(
        self,
        identity: ProductIdentity,
        session: StorageSession,
        revisions_reader: RevisionsReader | None = None,
    ) -> None:
        """Bind the handle as the core does; `open_product` records whether the caller named it."""
        super().__init__(identity, session, revisions_reader)
        self._named = False

    def _bind_label(self, label: str) -> None:
        """Rebind the handle to `label`, and close the manager it built under the old one."""
        identity = ProductIdentity.from_uri(
            self.identity.product_uri, format=self.identity.format, product_name=label
        )
        self.session = StorageSession(
            StorageBinding(identity=identity, driver=self.session.binding.driver)
        )
        self.identity = identity
        manager, self._manager = self._manager, None
        if manager is not None:
            manager.close()

    @property
    def archive(self) -> ProductArchive:
        """The archive commands of the product."""
        return ProductArchive(self)

    @property
    def release(self) -> ProductRelease:
        """The release commands of the product."""
        return ProductRelease(self)

    @property
    def snapshot(self) -> ProductSnapshot:
        """The metadata snapshot commands of the product."""
        return ProductSnapshot(self)

    @property
    def zarr(self) -> ProductZarr:
        """The Zarr maintenance commands of the product."""
        return ProductZarr(self)

    def adopt(
        self,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] = _ignore_line,
        warn: Callable[[str], None] = _ignore_line,
    ) -> AdoptionResult:
        """Adopt the store's current metadata as the product's baseline.

        Args:
            dry_run: Report what the adoption would record, and write nothing.
            report: Receives each progress line.
            warn: Receives each warning line.

        Returns:
            What the adoption recorded, or would record in a dry run.
        """
        return adopt_product(self, report=report, warn=warn, dry_run=dry_run)


def _read_revisions(
    product: _core_open.Product, mark_undone: bool
) -> tuple[ZarrMetadataRevisionRun, ...]:
    """Read the metadata revision runs of `product`; the reader that `open_product` binds."""
    return list_applied_zarr_metadata_revisions(product, mark_undone=mark_undone)


@contextmanager
def open_product(
    target: StorageUri | str,
    *,
    format: str,
    driver: StorageDriverConfig | None = None,
    product_name: str | None = None,
    require_label: bool = True,
) -> Iterator[Product]:
    """Open the product at `target` and yield its handle for the block.

    The store's recorded label is read before the handle exists, so a refusal writes
    nothing. When the block ends, also on an exception, the manager the handle built is
    closed. No storage setting is resolved from the process environment, and nothing is
    exported to it. The handle's `records` can list the applied metadata revisions.

    Args:
        target: The product URI. A string is parsed as a `StorageUri`.
        format: The product format, one of `zarr`, `parquet` or `tensogram`.
        driver: The storage driver settings. `None` uses the defaults: `fsspec`, no
            endpoint, no credentials.
        product_name: The label the caller expects. A store that records another
            label is refused. A store that records none opens under this label.
        require_label: Refuse a store that records no label. When `False`, such a
            store opens under `product_name`, else under the normalised URI.

    Yields:
        The handle of the open product.

    Raises:
        ValueError: `target` is not a storage URI, `format` is unknown, or
            `product_name` is empty.
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels.
    """
    with _core_open.open_product(
        target,
        format=format,
        driver=driver,
        product_name=product_name,
        require_label=require_label,
        revisions_reader=_read_revisions,
        product_class=Product,
    ) as product:
        # The core builds the handle from `product_class`, so it is this class.
        handle = cast(Product, product)
        # A given name is the caller's label, even when it equals the URI.
        handle._named = product_name is not None
        yield handle
