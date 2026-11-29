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

import importlib

import click

from firecube.core.config import StorageConfig

manager_module = importlib.import_module("firecube.cli.chunks._manager")
StorageDriverConfig = importlib.import_module(
    "firecube.core.storage.driver_config"
).StorageDriverConfig


def _recorded_label(uri, *, format, driver):
    return "TEST_PRODUCT.zarr"


def _manager_drivers_after(monkeypatch, product) -> list[object]:
    """Build the manager through a public question; return the driver of each one built.

    The public product has no manager to read. The real manager is built, so the driver it
    binds is the one the session passed on; only the storage read of the question is stubbed.
    """
    drivers: list[object] = []
    real = importlib.import_module("firecube.core.controlplane.manager").ChunkManager

    class _Recording(real):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            drivers.append(self.repo.binding.driver)

        def has_runs(self, **kwargs):
            return False

    monkeypatch.setattr("firecube.core.controlplane.manager.ChunkManager", _Recording)
    product.records.has_runs()
    return drivers


def _make_ctx(workspace):
    return click.Context(click.Command("chunks"), obj={"workspace": workspace})


def test_target_product_uses_default_driver_when_storage_config_missing(
    monkeypatch, temp_workspace
) -> None:
    calls: list[object | None] = []
    original = StorageDriverConfig.from_storage_config_or_default.__func__

    def _recording_factory(cls, config):
        calls.append(config)
        return original(cls, config)

    monkeypatch.setattr(
        StorageDriverConfig,
        "from_storage_config_or_default",
        classmethod(_recording_factory),
    )
    monkeypatch.setattr("firecube.core.product.open._recorded_label", _recorded_label)
    monkeypatch.setattr(manager_module, "get_config", lambda ctx: {})
    monkeypatch.setattr(manager_module, "get_storage_config", lambda *args, **kwargs: None)

    ctx = _make_ctx(temp_workspace)  # the context closes the product when it is collected
    product = manager_module.target_product(ctx, temp_workspace, "file:///tmp/TEST_PRODUCT.zarr")

    assert calls == [None]
    assert _manager_drivers_after(monkeypatch, product) == [
        StorageDriverConfig.from_storage_config_or_default(None)
    ]


def test_target_product_uses_storage_config_driver_when_present(
    monkeypatch, temp_workspace
) -> None:
    storage_config = StorageConfig(
        storage_type="s3",
        endpoint_url="https://example.com",
        access_key="ak",
        secret_key="sk",
        region="eu-west-1",
        path_style=False,
        storage_driver="obstore",
    )
    calls: list[object | None] = []
    original = StorageDriverConfig.from_storage_config_or_default.__func__

    def _recording_factory(cls, config):
        calls.append(config)
        return original(cls, config)

    monkeypatch.setattr(
        StorageDriverConfig,
        "from_storage_config_or_default",
        classmethod(_recording_factory),
    )
    monkeypatch.setattr("firecube.core.product.open._recorded_label", _recorded_label)
    monkeypatch.setattr(manager_module, "get_config", lambda ctx: {"storage": True})
    monkeypatch.setattr(
        manager_module,
        "get_storage_config",
        lambda *args, **kwargs: storage_config,
    )

    ctx = _make_ctx(temp_workspace)  # the context closes the product when it is collected
    product = manager_module.target_product(ctx, temp_workspace, "s3://bucket/TEST_PRODUCT.zarr")

    assert calls == [storage_config]
    assert _manager_drivers_after(monkeypatch, product) == [
        StorageDriverConfig.from_storage_config(storage_config)
    ]
