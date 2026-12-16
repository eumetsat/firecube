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

"""Parquet containment must preserve existing rows and their run records."""

from pathlib import Path
from typing import ClassVar, Literal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from firecube.core.storage.completion import StorageCompleter
from firecube.ingestor.errors import ResumeConflictError
from firecube.ingestor.runtime.engine import PipelineFailedBatchesError
from firecube.plugin_sdk import ExecutionParams, GenericParquetIngestor, PluginContext
from tests.helpers.storage import make_test_context

pytestmark = pytest.mark.integration


class _Parquet(GenericParquetIngestor):
    PRODUCT_NAME = "parquet_safety"
    name = "parquet_safety"

    def discover_source_files(self, ctx: PluginContext):
        return ["first", "second"]

    def build_dataset(self, group, batch, ctx: PluginContext):
        return pa.table({"item": batch.items, "value": [ctx.option("x_value", 1)]})

    def output_relpath(self, group, batch, ctx: PluginContext):
        return ctx.option("x_path") or super().output_relpath(group, batch, ctx)


def _context(root, mode, *, driver: Literal["fsspec", "obstore"] = "fsspec", **options):
    return make_test_context(
        root,
        product="parquet_safety",
        format="parquet",
        driver=driver,
        options={
            "pipeline_workers": 1,
            "pipeline_batch_size": 1,
            "no_progress": True,
            "cleanup_workspace": True,
            **options,
        },
        execution=ExecutionParams(write_mode=mode),
    )


@pytest.mark.parametrize("mode", ["direct", "staged"])
@pytest.mark.parametrize("flag", ["resume_existing", "force_reingest"])
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_reuse_refused_without_changing_prior_rows_or_runs(tmp_path, mode, flag, driver):
    host = _Parquet()
    host.run(_context(tmp_path, mode, driver=driver))
    target = tmp_path / "parquet_safety"
    before = {p.name: p.read_bytes() for p in target.glob("*.parquet")}
    assert len(before) == 2
    with pytest.raises(ResumeConflictError, match=r"fresh.*target"):
        _Parquet().run(_context(tmp_path, mode, driver=driver, **{flag: True, "x_value": 2}))
    assert {p.name: p.read_bytes() for p in target.glob("*.parquet")} == before
    runs = host._chunk_manager.list_runs(product="parquet_safety")
    assert len(runs) == 1
    assert runs[0].status == "complete"


@pytest.mark.parametrize("mode", ["direct", "staged"])
def test_untracked_existing_target_refused(tmp_path, mode):
    target = tmp_path / "parquet_safety"
    target.mkdir()
    old = target / "part-batch_0000.parquet"
    pq.write_table(pa.table({"value": [99]}), old)
    before = old.read_bytes()
    with pytest.raises(ResumeConflictError, match=r"fresh.*target"):
        _Parquet().run(_context(tmp_path, mode, force_reingest=True))
    assert old.read_bytes() == before


@pytest.mark.parametrize("mode", ["direct", "staged"])
def test_duplicate_plugin_output_path_never_overwrites_first_batch(tmp_path, mode):
    host = _Parquet()
    with pytest.raises(PipelineFailedBatchesError, match="already exists"):
        host.run(_context(tmp_path, mode, x_path="same.parquet"))
    runs = host._chunk_manager.list_runs(product="parquet_safety")
    assert [r.status for r in runs] == ["failed"]
    if mode == "direct":
        assert pq.read_table(tmp_path / "parquet_safety" / "same.parquet").to_pydict() == {
            "item": ["first"],
            "value": [1],
        }
    else:
        assert not list((tmp_path / "parquet_safety").glob("*.parquet"))


@pytest.mark.parametrize(
    "path", ["../outside.parquet", "/tmp/outside.parquet", ".firecube/data.parquet"]
)
def test_plugin_output_stays_inside_product_data(tmp_path, path):
    with pytest.raises(PipelineFailedBatchesError, match=r"relative.*data path"):
        _Parquet().run(_context(tmp_path, "direct", x_path=path))


def test_staged_destination_conflict_is_refused_before_promotion(tmp_path):
    target = tmp_path / "parquet_safety"

    class LateConflict(_Parquet):
        def build_dataset(self, group, batch, ctx: PluginContext):
            target.mkdir(exist_ok=True)
            pq.write_table(pa.table({"value": [99]}), target / "external.parquet")
            return super().build_dataset(group, batch, ctx)

    host = LateConflict()
    with pytest.raises(ResumeConflictError, match=r"fresh.*target"):
        host.run(_context(tmp_path, "staged"))
    assert [p.name for p in target.glob("*.parquet")] == ["external.parquet"]
    assert pq.read_table(target / "external.parquet").to_pydict() == {"value": [99]}
    assert [r.status for r in host._chunk_manager.list_runs(product="parquet_safety")] == ["failed"]


def test_claim_held_through_failed_promotion_and_released(tmp_path, monkeypatch):
    host = _Parquet()

    def fail_promotion(self, result, ctx):
        claims = host._chunk_manager.held_claims(product="parquet_safety")
        assert any(":fresh_output:" in c.domain for c in claims)
        raise OSError("promotion interrupted")

    monkeypatch.setattr(StorageCompleter, "complete_output", fail_promotion)
    with pytest.raises(OSError, match="promotion interrupted"):
        host.run(_context(tmp_path, "staged"))
    assert [r.status for r in host._chunk_manager.list_runs(product="parquet_safety")] == ["failed"]
    assert host._chunk_manager.held_claims(product="parquet_safety") == ()
    assert not list((tmp_path / "parquet_safety").glob("*.parquet"))


def test_discovery_failure_does_not_create_control_plane(tmp_path):
    class BadDiscovery(_Parquet):
        def discover_source_files(self, ctx: PluginContext):
            raise ValueError("invalid source")

    with pytest.raises(ValueError, match="invalid source"):
        BadDiscovery().run(_context(tmp_path, "direct"))
    assert not (tmp_path / "parquet_safety" / ".firecube").exists()


@pytest.fixture(scope="module")
def parquet_s3():
    import boto3
    from moto.server import ThreadedMotoServer

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket="parquet-safety")
    try:
        yield endpoint, client
    finally:
        server.stop()


@pytest.mark.s3
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
@pytest.mark.parametrize("mode", ["direct", "staged"])
@pytest.mark.parametrize("collision", [False, True])
def test_remote_lifecycle_preserves_parts(tmp_path, parquet_s3, driver, mode, collision):
    from firecube.core.credentials import Credentials
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri
    from firecube.ingestor.types.context import IngestContext, StorageContext

    endpoint, client = parquet_s3
    prefix = f"{driver}-{mode}-{collision}"
    target = f"s3://parquet-safety/{prefix}"
    session = StorageSession(
        StorageBinding(
            identity=ProductIdentity.from_uri(
                StorageUri.parse(target), "parquet", product_name="parquet_safety"
            ),
            driver=StorageDriverConfig(
                driver=driver,
                endpoint_url=endpoint,
                credentials=Credentials(access_key="testing", secret_key="testing"),
                region="us-east-1",
            ),
        )
    )

    def context(**extra):
        return IngestContext(
            source=str(tmp_path),
            target=target,
            output_format="parquet",
            storage=StorageContext(output=session),
            options={
                "pipeline_workers": 1 if collision else 2,
                "pipeline_batch_size": 1,
                "no_progress": True,
                "x_path": "same.parquet" if collision else None,
                **extra,
            },
            execution=ExecutionParams(write_mode=mode),
        )

    host = _Parquet()
    if collision:
        with pytest.raises(PipelineFailedBatchesError, match="already exists"):
            host.run(context())
    else:
        host.run(context())
    objects = client.list_objects_v2(Bucket="parquet-safety", Prefix=prefix + "/").get(
        "Contents", []
    )
    parts = {
        obj["Key"]: client.get_object(Bucket="parquet-safety", Key=obj["Key"])["Body"].read()
        for obj in objects
        if obj["Key"].endswith(".parquet")
    }
    expected_items = ["first", "second"]
    if collision:
        expected_items = ["first"] if mode == "direct" else []
    assert len(parts) == len(expected_items)
    rows = [
        item
        for data in parts.values()
        for item in pq.read_table(pa.BufferReader(data)).to_pydict()["item"]
    ]
    assert sorted(rows) == expected_items
    assert [r.status for r in host._chunk_manager.list_runs(product="parquet_safety")] == [
        "failed" if collision else "complete"
    ]
    with pytest.raises(ResumeConflictError):
        _Parquet().run(context(resume_existing=True))
    for key, data in parts.items():
        assert client.get_object(Bucket="parquet-safety", Key=key)["Body"].read() == data


_FOREIGN_WORDS = ("resume_existing", "force_reingest", "timestamp", "slot")


def _fail_after_bytes(monkeypatch):
    """Make the default writer's serialisation raise after it wrote some bytes."""
    real = pq.ParquetWriter.write_table

    def write_then_raise(self, *args, **kwargs):
        real(self, *args, **kwargs)
        raise OSError("disk full after some bytes")

    monkeypatch.setattr(pq.ParquetWriter, "write_table", write_then_raise)


def test_failed_write_leaves_no_file_under_part_name(tmp_path, monkeypatch):
    _fail_after_bytes(monkeypatch)
    with pytest.raises(PipelineFailedBatchesError, match="disk full"):
        _Parquet().run(_context(tmp_path, "direct", x_path="part.parquet"))
    root = tmp_path / "parquet_safety"
    assert not (root / "part.parquet").exists()
    assert not list(root.rglob("*.parquet"))


@pytest.mark.s3
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_failed_remote_write_leaves_no_object_under_part_name(
    tmp_path, parquet_s3, monkeypatch, driver
):
    from firecube.core.credentials import Credentials
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri
    from firecube.ingestor.types.context import IngestContext, StorageContext

    endpoint, client = parquet_s3
    prefix = f"failed-write-{driver}"
    target = f"s3://parquet-safety/{prefix}"
    session = StorageSession(
        StorageBinding(
            identity=ProductIdentity.from_uri(
                StorageUri.parse(target), "parquet", product_name="parquet_safety"
            ),
            driver=StorageDriverConfig(
                driver=driver,
                endpoint_url=endpoint,
                credentials=Credentials(access_key="testing", secret_key="testing"),
                region="us-east-1",
            ),
        )
    )
    _fail_after_bytes(monkeypatch)
    context = IngestContext(
        source=str(tmp_path),
        target=target,
        output_format="parquet",
        storage=StorageContext(output=session),
        options={
            "pipeline_workers": 1,
            "pipeline_batch_size": 1,
            "no_progress": True,
            "x_path": "part.parquet",
        },
        execution=ExecutionParams(write_mode="direct"),
    )
    with pytest.raises(PipelineFailedBatchesError, match="disk full"):
        _Parquet().run(context)
    objects = client.list_objects_v2(Bucket="parquet-safety", Prefix=prefix + "/").get(
        "Contents", []
    )
    assert [o["Key"] for o in objects if o["Key"].endswith(".parquet")] == []


def test_part_appearing_after_existence_check_keeps_its_bytes(tmp_path, monkeypatch):
    late = tmp_path / "parquet_safety" / "late.parquet"
    real = pq.ParquetWriter.write_table
    appeared: list[bool] = []

    def appear_then_write(self, *args, **kwargs):
        if not appeared:
            appeared.append(True)
            late.write_bytes(b"written by another writer")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetWriter, "write_table", appear_then_write)

    class OneItem(_Parquet):
        def discover_source_files(self, ctx: PluginContext):
            return ["only"]

    host = OneItem()
    with pytest.raises(PipelineFailedBatchesError):
        host.run(_context(tmp_path, "direct", x_path="late.parquet"))
    assert appeared
    assert late.read_bytes() == b"written by another writer"
    assert [r.status for r in host._chunk_manager.list_runs(product="parquet_safety")] == ["failed"]


class _Override(_Parquet):
    """A plugin that writes its own part and records the path it was handed."""

    handed: ClassVar[list[str]] = []
    fail: ClassVar[bool] = False

    def discover_source_files(self, ctx: PluginContext):
        return ["only"]

    def write_parquet(self, dataset, *, output_path, storage_options, ctx):
        type(self).handed.append(output_path)
        with open(output_path, "wb") as sink:
            sink.write(b"PAR1-plugin-bytes")
            if type(self).fail:
                raise OSError("plugin died mid-write")
        return 1


@pytest.fixture
def override():
    _Override.handed, _Override.fail = [], False
    return _Override


def test_overridden_write_parquet_bytes_reach_the_final_part_and_staging_is_removed(
    tmp_path, override
):
    # cleanup_workspace=False: whole-workspace cleanup would hide a leaked staging directory.
    context = _context(
        tmp_path,
        "direct",
        x_path="part.parquet",
        workspace=str(tmp_path / "ws"),
        cleanup_workspace=False,
    )
    override().run(context)
    final = tmp_path / "parquet_safety" / "part.parquet"
    assert final.read_bytes() == b"PAR1-plugin-bytes"
    assert override.handed and override.handed[0] != str(final)
    assert (tmp_path / "ws") in Path(override.handed[0]).parents
    assert not Path(override.handed[0]).parent.exists()


def test_overridden_write_parquet_failure_publishes_no_part_and_removes_staging(tmp_path, override):
    override.fail = True
    context = _context(
        tmp_path,
        "direct",
        x_path="part.parquet",
        workspace=str(tmp_path / "ws"),
        cleanup_workspace=False,
    )
    with pytest.raises(PipelineFailedBatchesError, match="plugin died mid-write"):
        override().run(context)
    assert override.handed
    assert list((tmp_path / "parquet_safety").rglob("*.parquet")) == []
    assert (tmp_path / "ws") in Path(override.handed[0]).parents
    assert not Path(override.handed[0]).parent.exists()


def test_overridden_write_parquet_never_replaces_a_part_that_appeared_first(tmp_path, override):
    late = tmp_path / "parquet_safety" / "late.parquet"
    real = _Override.write_parquet

    def appear_then_write(self, dataset, **kwargs):
        late.write_bytes(b"written by another writer")
        return real(self, dataset, **kwargs)

    _Override.write_parquet = appear_then_write  # type: ignore[method-assign]
    context = _context(
        tmp_path,
        "direct",
        x_path="late.parquet",
        workspace=str(tmp_path / "ws"),
        cleanup_workspace=False,
    )
    try:
        with pytest.raises(PipelineFailedBatchesError, match="already exists"):
            override().run(context)
    finally:
        _Override.write_parquet = real  # type: ignore[method-assign]
    assert late.read_bytes() == b"written by another writer"
    assert override.handed
    assert (tmp_path / "ws") in Path(override.handed[0]).parents
    assert not Path(override.handed[0]).parent.exists()


def test_parquet_row_group_size_splits_part_into_row_groups(tmp_path):
    class SixRows(_Parquet):
        def discover_source_files(self, ctx: PluginContext):
            return ["only"]

        def build_dataset(self, group, batch, ctx: PluginContext):
            return pa.table({"value": list(range(6))})

    SixRows().run(_context(tmp_path, "direct", parquet_row_group_size=2))
    (part,) = (tmp_path / "parquet_safety").glob("*.parquet")
    assert pq.ParquetFile(part).num_row_groups == 3


def _assert_names_no_foreign_option(error: BaseException, root) -> None:
    text = str(error).replace(str(root), "")
    assert text
    assert [w for w in _FOREIGN_WORDS if w in text] == []


def test_second_ingest_refusal_names_no_zarr_option(tmp_path):
    _Parquet().run(_context(tmp_path, "direct"))
    with pytest.raises(ResumeConflictError) as raised:
        _Parquet().run(_context(tmp_path, "direct"))
    _assert_names_no_foreign_option(raised.value, tmp_path)


def test_refusal_after_failed_run_names_no_zarr_option(tmp_path):
    with pytest.raises(PipelineFailedBatchesError):
        _Parquet().run(_context(tmp_path, "direct", x_path="same.parquet"))
    with pytest.raises(ResumeConflictError) as raised:
        _Parquet().run(_context(tmp_path, "direct", x_path="same.parquet"))
    _assert_names_no_foreign_option(raised.value, tmp_path)


def test_failed_batch_error_names_no_zarr_option(tmp_path):
    with pytest.raises(PipelineFailedBatchesError) as raised:
        _Parquet().run(_context(tmp_path, "direct", x_path="same.parquet"))
    _assert_names_no_foreign_option(raised.value, tmp_path)


def test_delete_span_refused_on_parquet_product_and_changes_nothing(tmp_path):
    import firecube
    from firecube.core.errors import ConfigurationError

    _Parquet().run(_context(tmp_path, "direct"))
    target = tmp_path / "parquet_safety"
    parts = {p.name: p.read_bytes() for p in target.glob("*.parquet")}
    with firecube.open_product(target.as_uri(), format="parquet", require_label=False) as product:
        spans = product.records.list_spans()
        assert spans
        plan = product.chunks.delete_span_plan()
        with pytest.raises(ConfigurationError):
            product.chunks.delete_span(plan, yes_i_really_mean_it=True)
        assert product.records.list_spans() == spans
    assert {p.name: p.read_bytes() for p in target.glob("*.parquet")} == parts
