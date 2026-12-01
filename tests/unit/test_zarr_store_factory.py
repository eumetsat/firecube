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

"""Unit tests for ZarrStoreFactory: create_zarr_store."""

# pyright: reportAttributeAccessIssue=false

import pickle
from pathlib import Path

import pytest
import zarr
from zarr.storage import FsspecStore, LocalStore, ObjectStore

from firecube.core.config import StorageConfig
from firecube.core.filesystem.store_factory import (
    ZarrStoreHandle,
    create_obstore_store,
    create_zarr_store,
)


@pytest.mark.unit
class TestCreateZarrStore:
    """Tests for create_zarr_store driver dispatch."""

    def test_obstore_returns_handle_for_obstore(self):
        """obstore driver returns a uniform handle with an object store."""
        sc = StorageConfig(storage_type="local", storage_driver="obstore")
        result = create_zarr_store(uri="/tmp/test.zarr", storage_config=sc)
        assert isinstance(result, ZarrStoreHandle)
        assert isinstance(result.store, ObjectStore)

    def test_fsspec_s3_handle_carries_storage_options(self):
        sc = StorageConfig(
            storage_type="s3",
            endpoint_url="http://localhost:9000",
            access_key="key",
            secret_key="secret",
            region="us-east-1",
            storage_driver="fsspec",
        )
        sc.bucket = "test-bucket"  # type: ignore[attr-defined]
        result = create_zarr_store(uri="s3://test-bucket/test.zarr", storage_config=sc)
        assert isinstance(result, ZarrStoreHandle)
        assert isinstance(result.store, FsspecStore)
        assert result.store.path == "test-bucket/test.zarr"
        fs = result.store.fs
        assert (fs.key, fs.secret) == ("key", "secret")
        assert fs.client_kwargs == {
            "endpoint_url": "http://localhost:9000",
            "region_name": "us-east-1",
        }
        assert fs.config_kwargs == {"s3": {"addressing_style": "path"}}

    @pytest.mark.parametrize("driver", ["fsspec", "obstore"])
    def test_uniform_handle_both_drivers(self, tmp_path: Path, driver: str):
        """Callers can splat handle kwargs into zarr without branching."""
        target = tmp_path / f"{driver}.zarr"
        sc = StorageConfig(storage_type="local", storage_driver=driver)
        handle = create_zarr_store(uri=str(target), storage_config=sc, mode="w")

        root = zarr.open_group(**handle.zarr_kwargs(), mode="w", zarr_format=3)
        root.attrs["driver"] = driver

        reopened = zarr.open_group(**handle.zarr_kwargs(), mode="a", zarr_format=3)
        assert reopened.attrs["driver"] == driver

    def test_zarr_kwargs_is_only_the_store(self):
        handle = ZarrStoreHandle(store=object(), target_uri="/tmp/test.zarr")
        assert handle.zarr_kwargs() == {"store": handle.store}


@pytest.mark.unit
class TestCreateZarrStoreStorageOptions:
    def test_fsspec_local_returns_a_local_store_without_storage_options(self):
        sc = StorageConfig(storage_type="local", storage_driver="fsspec")
        result = create_zarr_store(uri="/tmp/test.zarr", storage_config=sc)
        assert isinstance(result.store, LocalStore)
        assert not hasattr(result, "storage_options")

    def test_obstore_returns_an_object_store_without_storage_options(self):
        sc = StorageConfig(storage_type="local", storage_driver="obstore")
        result = create_zarr_store(uri="/tmp/test.zarr", storage_config=sc)
        assert isinstance(result.store, ObjectStore)
        assert not hasattr(result, "storage_options")

    def test_obstore_s3_returns_an_object_store_without_storage_options(self):
        sc = StorageConfig(
            storage_type="s3",
            endpoint_url="http://localhost:9000",
            access_key="key",
            secret_key="secret",
            region="us-east-1",
            storage_driver="obstore",
        )
        sc.bucket = "test-bucket"  # type: ignore[attr-defined]
        result = create_zarr_store(uri="s3://test-bucket/test.zarr", storage_config=sc)
        assert isinstance(result.store, ObjectStore)
        assert not hasattr(result, "storage_options")


@pytest.mark.unit
def test_obstore_allow_http_store_round_trips_through_pickle() -> None:
    """Dask tokenizes a store by pickling it; an http endpoint must not panic the pickle."""
    sc = StorageConfig(
        storage_type="s3",
        endpoint_url="http://localhost:9000",
        access_key="key",
        secret_key="secret",
        region="us-east-1",
        storage_driver="obstore",
    )
    store = create_obstore_store("s3://test-bucket/test.zarr", sc)
    restored = pickle.loads(pickle.dumps(store))
    assert (restored.prefix, restored.config) == (store.prefix, store.config)
