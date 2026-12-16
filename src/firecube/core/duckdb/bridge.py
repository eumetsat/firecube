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

from typing import TYPE_CHECKING, Any, cast

from fsspec import AbstractFileSystem

from firecube.core.errors import ConfigurationError, Message, Param

if TYPE_CHECKING:
    from firecube.core.storage.session import StorageSession

_DUCKDB_OBSTORE_REMOTE_MESSAGE = Message(
    "DuckDB remote parquet is not supported under storage_driver=obstore. "
    "Re-run this command with {storage_driver}=fsspec.",
    storage_driver=Param("storage_driver"),
)


class _ReadThroughFilesystem(AbstractFileSystem):
    """Forward every call to the storage layer's fsspec instance.

    The wrapper builds no filesystem and holds no configuration. It keeps the protocol
    of the instance, because DuckDB routes paths by protocol. A read open passes
    `cache_type="none"`, so DuckDB's own read sizes reach the store unchanged.
    """

    # A cached instance would be shared by key and would outlive the session.
    cachable = False

    def __init__(self, inner: AbstractFileSystem) -> None:
        super().__init__(skip_instance_cache=True)
        self._inner = inner
        self.protocol = inner.protocol  # pyright: ignore[reportAttributeAccessIssue]

    def _strip_protocol(self, path: Any) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self._inner._strip_protocol(path)

    def open(self, path: str, mode: str = "rb", *args: Any, **kwargs: Any) -> Any:
        """Open `path` on the inner filesystem; a read opens with `cache_type="none"`."""
        if "r" in mode:
            kwargs.setdefault("cache_type", "none")
        return self._inner.open(path, mode, *args, **kwargs)

    def _open(self, path: str, mode: str = "rb", *args: Any, **kwargs: Any) -> Any:
        return self.open(path, mode, *args, **kwargs)

    def ls(self, path: str, detail: bool = True, **kwargs: Any) -> Any:
        """List `path` on the inner filesystem."""
        return self._inner.ls(path, detail=detail, **kwargs)

    def info(self, path: str, **kwargs: Any) -> Any:
        """Return the inner filesystem's entry for `path`."""
        return self._inner.info(path, **kwargs)

    def glob(self, path: str, *args: Any, **kwargs: Any) -> Any:
        """Expand the pattern `path` on the inner filesystem."""
        return self._inner.glob(path, *args, **kwargs)

    def find(self, path: str, *args: Any, **kwargs: Any) -> Any:
        """List files under `path` on the inner filesystem."""
        return self._inner.find(path, *args, **kwargs)

    def exists(self, path: str, **kwargs: Any) -> Any:
        """Return whether `path` exists on the inner filesystem."""
        return self._inner.exists(path, **kwargs)

    def isdir(self, path: str) -> Any:
        """Return whether `path` is a directory on the inner filesystem."""
        return self._inner.isdir(path)

    def isfile(self, path: str) -> Any:
        """Return whether `path` is a file on the inner filesystem."""
        return self._inner.isfile(path)

    def size(self, path: str) -> Any:
        """Return the size of `path` on the inner filesystem."""
        return self._inner.size(path)

    def modified(self, path: str) -> Any:
        """Return the modification time of `path` on the inner filesystem."""
        return self._inner.modified(path)

    def cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> Any:
        """Read a byte range of `path` from the inner filesystem."""
        return self._inner.cat_file(path, start=start, end=end, **kwargs)

    def rm(self, path: Any, recursive: bool = False, maxdepth: int | None = None) -> Any:
        """Remove `path` on the inner filesystem."""
        return self._inner.rm(path, recursive=recursive, maxdepth=maxdepth)

    def rm_file(self, path: str) -> Any:
        """Remove the file `path` on the inner filesystem."""
        return self._inner.rm_file(path)

    def mkdir(self, path: str, create_parents: bool = True, **kwargs: Any) -> Any:
        """Create the directory `path` on the inner filesystem."""
        return self._inner.mkdir(path, create_parents=create_parents, **kwargs)

    def makedirs(self, path: str, exist_ok: bool = False) -> Any:
        """Create `path` and its parents on the inner filesystem."""
        return self._inner.makedirs(path, exist_ok=exist_ok)


def duckdb_filesystem(session: StorageSession) -> AbstractFileSystem | None:
    """Return the filesystem DuckDB reads the product through, or `None` for a local product.

    Args:
        session: Storage session of the product.

    Returns:
        A forwarding filesystem over the storage layer's own fsspec instance, which opens
        files for reading with `cache_type="none"`; `None` when the product is local.

    Raises:
        ConfigurationError: The product is remote and the driver is obstore.
    """
    if not session.product.product_uri.is_remote():
        return None
    if session.driver.driver == "obstore":
        raise ConfigurationError(_DUCKDB_OBSTORE_REMOTE_MESSAGE)
    inner = cast(Any, session.fs()).fsspec_instance()
    return _ReadThroughFilesystem(inner)
