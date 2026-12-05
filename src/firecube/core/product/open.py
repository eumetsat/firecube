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

"""Open a product store under the label it records, for the length of one block.

The package `__init__` does not re-export this module: the control plane imports
`firecube.core.product`, and a re-export would close an import cycle.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, cast

from firecube.core.controlplane.product_label import recorded_product_label
from firecube.core.errors import (
    Message,
    ProductLabelConflictError,
    ProductLabelMismatchError,
    ProductLabelMissingError,
)
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.records import ProductRecords, RevisionsReader


class Product:
    """An open product store, bound to the label the store records.

    `open_product` builds it; do not construct it yourself. `.records` reads the
    control-plane records. `.session` and `.manager` expose `StorageSession` and
    `ChunkManager`. They serve the engine and the product methods and are not part of the
    public contract. Both refuse after the block of `open_product` has ended.

    Attributes:
        identity: The product's URI, control root, format and label.
        settles_label: Whether `open_product` was asked to settle the label; only adopt reads it.
    """

    __slots__ = (
        "_closed",
        "_manager",
        "_records",
        "_revisions_reader",
        "_session",
        "identity",
        "settles_label",
    )

    def __init__(
        self,
        identity: ProductIdentity,
        session: StorageSession,
        revisions_reader: RevisionsReader | None = None,
        *,
        settles_label: bool = False,
    ) -> None:
        """Bind the handle to `identity` and `session`; build no manager yet.

        Args:
            identity: The product's identity, labelled as the store records it.
            session: The storage session bound to `identity`.
            revisions_reader: Reads the metadata revision runs for `.records`; `None` leaves
                `list_applied_metadata_revisions` unavailable.
            settles_label: Let adopt stamp the label on records that name several labels.
        """
        self.identity = identity
        self.settles_label = settles_label
        self._session = session
        self._revisions_reader = revisions_reader
        self._manager: ChunkManager | None = None
        self._records: ProductRecords | None = None
        self._closed = False

    @property
    def label(self) -> str:
        """The product label of the open store."""
        return self.identity.product_name

    @property
    def records(self) -> ProductRecords:
        """The read view of the store's control-plane records.

        It builds the manager on its first question. A question after the block of
        `open_product` has ended raises `RuntimeError`.
        """
        if self._records is None:
            from firecube.core.product.records import ProductRecords

            reader = self._revisions_reader
            self._records = ProductRecords(
                self, None if reader is None else lambda mark_undone: reader(self, mark_undone)
            )
        return self._records

    @property
    def session(self) -> StorageSession:
        """The storage session bound to `identity`.

        Raises:
            RuntimeError: The block of `open_product` has ended.
        """
        self._require_open()
        return self._session

    @property
    def manager(self) -> ChunkManager:
        """The control-plane manager of the store, built on first use.

        `open_product` closes it when the block ends.

        Raises:
            RuntimeError: The block of `open_product` has ended.
        """
        self._require_open()
        if self._manager is None:
            self._manager = self._session.control_plane()
        return self._manager

    def _require_open(self) -> None:
        """Refuse a handle whose `open_product` block has ended.

        Raises:
            RuntimeError: The block of `open_product` has ended.
        """
        if self._closed:
            raise RuntimeError(
                f"the product at {self.identity.product_uri.to_str()} is closed; "
                "open it again to use it"
            )

    def _close(self) -> None:
        """Close the manager this handle built, if any; refuse the session and manager after that."""
        self._closed = True
        manager, self._manager = self._manager, None
        if manager is not None:
            manager.close()


@contextmanager
def open_product(
    target: StorageUri | str,
    *,
    format: str,
    driver: StorageDriverConfig | None = None,
    product_name: str | None = None,
    require_label: bool = True,
    revisions_reader: RevisionsReader | None = None,
    settle_label: bool = False,
) -> Iterator[Product]:
    """Open the product at `target` and yield its handle for the block.

    The store's recorded label is read before the handle exists, so a refusal writes
    nothing. When the block ends, also on an exception, the manager the handle built is
    closed and the handle refuses its session and manager. A setting given in `driver` is
    never overridden by the environment, and `open_product` exports nothing to it. With the
    `fsspec` driver, a setting left out of `driver` can come from the `AWS_*` environment.

    Args:
        target: The product URI. A string is parsed as a `StorageUri`.
        format: The product format, one of `zarr`, `parquet` or `tensogram`.
        driver: The storage driver settings, built with `StorageDriverConfig.from_options`.
            `None` uses the defaults: `fsspec`, no endpoint, no credentials.
        product_name: The label the caller expects. A store that records another
            label is refused. A store that records none opens under this label.
        require_label: Refuse a store that records no label. When `False`, such a
            store opens under `product_name`, else under the normalised URI.
        revisions_reader: Reads the metadata revision runs for `Product.records`. The
            public `open_product` binds it; `None` leaves
            `list_applied_metadata_revisions` unavailable.
        settle_label: Open an unstamped store whose records name several labels,
            `product_name` among them, under `product_name`. Opening writes no stamp; only
            adopt passes it.

    Yields:
        The handle of the open product.

    Raises:
        ValueError: `target` is not a storage URI, `format` is unknown, `product_name`
            is empty, or `settle_label` is set without `product_name`.
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels, and
            `settle_label` is unset or `product_name` is not one of them.
    """
    uri = target if isinstance(target, StorageUri) else StorageUri.parse(target)
    if product_name is not None and not product_name:
        raise ValueError(f"product_name must not be empty. URI: {uri.to_str()}")
    if settle_label and product_name is None:
        raise ValueError(f"settle_label needs product_name. URI: {uri.to_str()}")
    driver_config = (
        driver if driver is not None else StorageDriverConfig.from_storage_config_or_default(None)
    )
    label = _label(
        uri,
        format=format,
        driver=driver_config,
        product_name=product_name,
        require_label=require_label,
        settle=product_name if settle_label else None,
    )
    identity = ProductIdentity.from_uri(uri, format=format, product_name=label)
    session = StorageSession(StorageBinding(identity=identity, driver=driver_config))
    product = Product(identity, session, revisions_reader, settles_label=settle_label)
    try:
        yield product
    finally:
        product._close()


def _label(
    uri: StorageUri,
    *,
    format: str,
    driver: StorageDriverConfig,
    product_name: str | None,
    require_label: bool,
    settle: str | None,
) -> str:
    """Return the label the product at `uri` opens under, or refuse the store.

    Records that name several labels, `settle` among them, open under `settle`.

    Raises:
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels, and
            `settle` is not one of them.
    """
    try:
        recorded = _recorded_label(uri, format=format, driver=driver)
    except ProductLabelConflictError as exc:
        if settle is None or settle not in exc.labels:
            raise
        recorded = settle
    if recorded is None:
        if require_label:
            raise ProductLabelMissingError(uri.to_str())
        return product_name if product_name is not None else uri.to_str()
    if product_name is not None and product_name != recorded:
        raise ProductLabelMismatchError(
            Message(
                "Product label {given!r} is refused: the product at {product_uri} records "
                "the label {product!r}.",
                given=product_name,
                product=recorded,
                product_uri=uri.to_str(),
            ),
            given=product_name,
            recorded=recorded,
        )
    return recorded


def _recorded_label(uri: StorageUri, *, format: str, driver: StorageDriverConfig) -> str | None:
    """Return the label the store at `uri` records, or `None`; reads through a URI-labelled binding."""
    binding = StorageBinding(
        identity=ProductIdentity.from_uri(uri, format=format, product_name=uri.to_str()),
        driver=driver,
    )
    return recorded_product_label(cast(StorageFilesystemFull, StorageSession(binding).fs()), uri)
