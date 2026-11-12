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

"""The Zarr store that a metadata document write targets, shared by metadata and upgrade."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from zarr.abc.store import Store

    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.storage.session import StorageSession
    from firecube.core.zarr.guard.metadata_authority import MetadataScope


@dataclass(frozen=True)
class MetadataTarget:
    """The product a plan writes: its control plane and the Zarr store of its documents.

    Attributes:
        manager: The product's control plane.
        product: The logical product name.
        store: The Zarr store the documents are put into.
        scope: The metadata scope of `store`, bound to it.
    """

    manager: ChunkManager
    product: str
    store: Store
    scope: MetadataScope


def open_metadata_target(*, session: StorageSession, manager: ChunkManager) -> MetadataTarget:
    """Open the Zarr store of the session's product for document writes, bound to its scope."""
    from zarr.storage import FsspecStore

    from firecube.core.zarr.guard._unit_locks import _store_identity
    from firecube.core.zarr.guard.metadata_authority import MetadataScope

    product_uri = session.product.product_uri
    handle = session.zarr.create_store(product_uri, mode="r+")
    store = handle.store
    if isinstance(store, str):
        store = FsspecStore.from_url(store, storage_options=handle.storage_options, read_only=False)
    scope = MetadataScope(_store_identity(product_uri.to_str(), store), "", backing=store)
    return MetadataTarget(
        manager=manager, product=session.product.product_name, store=store, scope=scope
    )
