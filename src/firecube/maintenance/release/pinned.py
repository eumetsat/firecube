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

"""Read the payload of a release that pins object versions, through a read-only Zarr store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from firecube.core.controlplane.releases import RELEASE_KIND_PINNED
from firecube.core.controlplane.types import CONTROL_DIRNAME
from firecube.core.errors import Message
from firecube.core.filesystem.protocol import ObjectVersions
from firecube.maintenance.release.errors import ReleaseNotPinnedError, ReleaseRefusedError

if TYPE_CHECKING:
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri


def pinned_versions(inventory: Inventory) -> dict[str, tuple[str, int]]:
    """Return the version id and size of each payload object an inventory pins."""
    control = f"{CONTROL_DIRNAME}/"
    return {
        item.key: (str(item.version_id), item.size)
        for item in inventory.objects
        if not item.key.startswith(control)
        and not item.delete_marker
        and item.version_id is not None
    }


def pinned_store(
    store: Any, fs: Any, root: StorageUri, versions: Mapping[str, tuple[str, int]]
) -> Any:
    """Wrap *store* so every read names the version a release recorded; refuse writes.

    *versions* maps each key to its version id and recorded size. A byte range is
    clipped to that size and fetched as a ranged request, never as the whole object.
    """
    from zarr.abc.store import OffsetByteRequest, RangeByteRequest, SuffixByteRequest
    from zarr.storage import WrapperStore

    def bounds(byte_range: Any, size: int) -> tuple[int, int]:
        if isinstance(byte_range, RangeByteRequest):
            return min(byte_range.start, size), min(byte_range.end, size)
        if isinstance(byte_range, OffsetByteRequest):
            return min(byte_range.offset, size), size
        if isinstance(byte_range, SuffixByteRequest):
            return max(size - byte_range.suffix, 0), size
        raise ValueError(f"unknown byte range {byte_range!r}")

    def read(key: str, version: str, size: int, byte_range: Any) -> bytes:
        uri = root.join(key)
        if byte_range is None:
            start, stop = 0, size
            data = fs.read_version(uri, version)
        else:
            start, stop = bounds(byte_range, size)
            data = fs.read_version(uri, version, start=start, end=stop) if stop > start else b""
        if len(data) != max(stop - start, 0):
            raise OSError(
                f"{uri.to_str()} version {version!r}: bytes {start}-{stop} of the recorded "
                f"{size} came back as {len(data)} bytes"
            )
        return data

    class PinnedStore(WrapperStore[Any]):
        """Reads and lists the release's keys at their recorded versions; other keys are absent."""

        async def get(self, key: str, prototype: Any, byte_range: Any = None) -> Any:
            recorded = versions.get(key)
            if recorded is None:
                return None
            version, size = recorded
            data = await asyncio.to_thread(read, key, version, size, byte_range)
            return prototype.buffer.from_bytes(data)

        async def get_partial_values(self, prototype: Any, key_ranges: Iterable[Any]) -> list[Any]:
            return [await self.get(key, prototype, byte_range) for key, byte_range in key_ranges]

        async def _get_many(
            self, requests: Iterable[tuple[str, Any, Any]]
        ) -> AsyncGenerator[tuple[str, Any], None]:
            for key, prototype, byte_range in requests:
                yield key, await self.get(key, prototype, byte_range)

        async def exists(self, key: str) -> bool:
            return key in versions

        async def list(self) -> AsyncIterator[str]:
            for key in versions:
                yield key

        async def list_prefix(self, prefix: str) -> AsyncIterator[str]:
            for key in versions:
                if key.startswith(prefix):
                    yield key

        async def list_dir(self, prefix: str) -> AsyncIterator[str]:
            prefix = prefix.rstrip("/")
            lead = f"{prefix}/" if prefix else ""
            seen: set[str] = set()
            for key in versions:
                if key.startswith(lead):
                    name = key[len(lead) :].split("/", 1)[0]
                    if name not in seen:
                        seen.add(name)
                        yield name

        async def is_empty(self, prefix: str) -> bool:
            if prefix != "" and not prefix.endswith("/"):
                prefix += "/"
            return not any(key.startswith(prefix) for key in versions)

        async def set(self, key: str, value: Any) -> None:
            raise PermissionError(f"the pinned source store is read-only: {key}")

        async def delete(self, key: str) -> None:
            raise PermissionError(f"the pinned source store is read-only: {key}")

    return PinnedStore(store)


def open_release_store(product: Product, version: str) -> Any:
    """Return a read-only Zarr store whose every key reads at the version release `version` pins.

    The store lists the release's payload objects only. A key the release lacks reads as
    absent, and a write raises `PermissionError`. Close nothing: the store holds no claim.

    Args:
        product: The open product, from `open_product`.
        version: The release to read.

    Raises:
        ReleaseNotFoundError: No such release.
        ReleaseNotPinnedError: The release records no object versions.
        ReleaseRefusedError: The storage driver cannot read an object by version.
        ManifestError: The release's inventory is missing or malformed.
    """
    from zarr.storage import FsspecStore

    session = product.session
    manager = session.control_plane()
    try:
        release = manager.read_release(session.product.product_name, version)
        if release.kind != RELEASE_KIND_PINNED:
            raise ReleaseNotPinnedError(
                Message(
                    "The release {version!r} records no object versions, so no store can be "
                    "pinned to it.",
                    version=release.version,
                ),
                version=release.version,
                kind=release.kind,
                artifact=release.artifact,
            )
        inventory = manager.read_inventory(session.product.product_name, release.inventory)
    finally:
        manager.close()
    fs = session.fs()
    if ObjectVersions not in fs.capabilities():
        raise ReleaseRefusedError(
            Message(
                "The release {version!r} records object versions, and the storage driver "
                "{driver} cannot read an object by version.",
                version=release.version,
                driver=session.driver.driver,
            ),
            version=release.version,
        )
    root = session.product.product_uri
    handle = session.zarr.create_store(root, mode="r")
    store = handle.store
    if isinstance(store, str):
        store = FsspecStore.from_url(store, storage_options=handle.storage_options, read_only=True)
    return pinned_store(store, fs, root, pinned_versions(inventory))
