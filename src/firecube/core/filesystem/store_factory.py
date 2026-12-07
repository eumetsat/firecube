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

"""ZarrStoreFactory — driver-aware zarr store construction."""

# pyright: reportAttributeAccessIssue=false

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlparse

from zarr.storage import LocalStore as _ZarrLocalStore

if TYPE_CHECKING:
    from obstore.store import ClientConfig, S3Config

    from firecube.core.config import StorageConfig


log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ZarrStoreHandle:
    """Uniform zarr-store handle for both storage drivers.

    ``store`` is a zarr ``Store`` that carries every storage setting, never a URI string.
    Splat ``handle.zarr_kwargs()`` into ``zarr.open_group()``, ``xr.open_zarr()`` or
    ``Dataset.to_zarr()``.
    """

    store: Any
    target_uri: str

    def zarr_kwargs(self) -> dict[str, Any]:
        """Return the keyword arguments of zarr and xarray store-opening APIs."""
        return {"store": self.store}


class _ComparableLocalStore(_ZarrLocalStore):
    """LocalStore adapter with path-string compatibility for legacy callers."""

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, str):
            return other == str(self.root) or other == str(self)
        return super().__eq__(other)


def create_obstore_store(uri: str, storage_config: StorageConfig) -> Any:
    """Construct an obstore store for the given URI and config.

    Returns S3Store for s3:// URIs, LocalStore for local paths.
    Import-guarded — requires obstore to be installed.
    """
    from firecube.core.filesystem._obstore_compat import (
        LocalStore,
        S3Store,
        require_obstore,
    )

    require_obstore()

    from firecube.core.storage.uri import StorageUri
    from firecube.core.uris import is_remote_target, local_path_from_target

    if is_remote_target(uri):
        parsed = StorageUri.parse(uri)
        config: dict[str, Any] = {}
        if parsed.protocol == "s3" and storage_config.anonymous:
            config["skip_signature"] = True
            if storage_config.access_key is not None or storage_config.secret_key is not None:
                log.warning(
                    "S3 anonymous access requested; credentials dropped because anonymous wins"
                )
        elif storage_config.access_key:
            config["aws_access_key_id"] = storage_config.access_key
        if not (parsed.protocol == "s3" and storage_config.anonymous) and storage_config.secret_key:
            config["aws_secret_access_key"] = storage_config.secret_key
        client_options: ClientConfig | None = None
        if storage_config.endpoint_url:
            config["aws_endpoint"] = storage_config.endpoint_url
            if urlparse(storage_config.endpoint_url).scheme == "http":
                client_options = {"allow_http": True}
        if storage_config.region:
            config["aws_region"] = storage_config.region
        if storage_config.path_style:
            config["aws_virtual_hosted_style_request"] = "false"
        return S3Store(
            bucket=parsed.authority,
            prefix=parsed.path.lstrip("/").rstrip("/") or None,
            config=cast("S3Config", config),
            client_options=client_options,
        )
    else:
        local_path = str(local_path_from_target(uri))
        return LocalStore(prefix=local_path, mkdir=True)


def create_zip_store(*, target: str, mode: Literal["r", "w"]) -> ZarrStoreHandle:
    """Build a single-file zip Zarr store on the local filesystem.

    Args:
        target: Local path or ``file://`` URI of the ``.zip`` file.
        mode: ``"r"`` to read an existing archive, ``"w"`` to create a new
            one. ``"w"`` truncates an existing file.

    Returns:
        A handle wrapping a ``zarr.storage.ZipStore``. The caller must close
        ``handle.store`` when done; a written archive is unreadable until
        it is closed.

    Raises:
        ValueError: If ``mode`` is not ``"r"`` or ``"w"``, or if ``target``
            is a remote URI.
    """
    if mode not in {"r", "w"}:
        raise ValueError(f"zip store mode must be 'r' or 'w', got {mode!r}")
    from zarr.storage import ZipStore

    from firecube.core.uris import is_remote_target, local_path_from_target

    if is_remote_target(target):
        raise ValueError(f"ZipStore is not supported for remote targets: {target}")
    store = ZipStore(local_path_from_target(target), mode=mode)
    return ZarrStoreHandle(store=store, target_uri=target)


def create_zarr_store(
    *,
    uri: str,
    storage_config: StorageConfig,
    mode: str = "w",
) -> ZarrStoreHandle:
    """Build a uniform zarr-store handle for the configured driver.

    Every branch returns a configured store object, so a caller never opens a
    client without the settings. Splat ``handle.zarr_kwargs()`` into zarr or xarray.

    Args:
        uri: The store's URI or local path.
        storage_config: The driver and the settings of the store.
        mode: ``"r"`` builds a read-only store; any other mode a writable one.

    Returns:
        A handle whose ``store`` is a zarr ``Store``.
    """
    store_read_only = mode == "r"
    if storage_config.storage_driver == "fsspec":
        from firecube.core.uris import is_remote_target, local_path_from_target

        if is_remote_target(uri):
            from zarr.storage import FsspecStore

            storage_options: dict[str, Any] | None = None
            if storage_config.storage_type == "s3":
                from firecube.core.filesystem.ops import fs_kwargs_for_uri

                storage_options = fs_kwargs_for_uri(uri, storage_config=storage_config)
            store = FsspecStore.from_url(
                uri, storage_options=storage_options, read_only=store_read_only
            )
            return ZarrStoreHandle(store=store, target_uri=uri)

        return ZarrStoreHandle(
            store=_ComparableLocalStore(local_path_from_target(uri), read_only=store_read_only),
            target_uri=uri,
        )

    from firecube.core.filesystem._obstore_compat import require_obstore

    require_obstore()

    from zarr.storage import ObjectStore

    raw_store = create_obstore_store(uri, storage_config)
    return ZarrStoreHandle(store=ObjectStore(raw_store, read_only=store_read_only), target_uri=uri)
