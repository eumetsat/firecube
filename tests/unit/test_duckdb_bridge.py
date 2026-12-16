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

from typing import Literal

import pytest
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem

from firecube.core.duckdb.bridge import (
    _DUCKDB_OBSTORE_REMOTE_MESSAGE,
    duckdb_filesystem,
)
from firecube.core.errors import ConfigurationError
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri


def _session(uri: str, driver_config: StorageDriverConfig) -> StorageSession:
    product_uri = StorageUri.from_local_path(uri) if uri.startswith("/") else StorageUri.parse(uri)
    return StorageSession(
        StorageBinding(
            identity=ProductIdentity.from_uri(product_uri, "parquet", product_name="test_product"),
            driver=driver_config,
        )
    )


@pytest.mark.unit
@pytest.mark.parametrize("uri", ["/tmp/d.parquet", "s3://b/d.parquet"])
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_duckdb_filesystem_routes_by_locality_and_driver(
    uri: str, driver: Literal["fsspec", "obstore"]
) -> None:
    session = _session(uri, StorageDriverConfig(driver=driver))
    if uri.startswith("/"):
        assert duckdb_filesystem(session) is None
    elif driver == "obstore":
        with pytest.raises(ConfigurationError, match=_DUCKDB_OBSTORE_REMOTE_MESSAGE):
            duckdb_filesystem(session)
    else:
        assert duckdb_filesystem(session)._inner is session.fs().fsspec_instance()  # type: ignore[union-attr]


@pytest.mark.unit
def test_duckdb_filesystem_reads_exact_range(monkeypatch: pytest.MonkeyPatch) -> None:
    ranges: list[int] = []

    class _File(AbstractBufferedFile):
        _fetch_range = lambda self, start, end: ranges.append(end - start) or bytes(end - start)  # noqa: E731

    class _Fs(AbstractFileSystem):
        def _open(  # type: ignore[override]
            self,
            path,
            mode="rb",
            block_size=None,
            autocommit=True,
            cache_options=None,
            **kwargs,
        ):
            return _File(self, path, mode, size=10_000, **kwargs)

    monkeypatch.setattr("firecube.core.filesystem.ops._build_fsspec_filesystem", lambda *_: _Fs())
    wrapper = duckdb_filesystem(_session("s3://b/d.parquet", StorageDriverConfig(driver="fsspec")))
    for opener in (wrapper.open, wrapper._inner.open):  # type: ignore[union-attr]
        with opener("b/d.parquet") as f:
            f.seek(100)
            f.read(10)
    assert ranges == [10, 9900]
