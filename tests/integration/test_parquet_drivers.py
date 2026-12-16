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


"""DuckDB driver integration suite.

Exercises the public door ``Product.parquet.consolidate`` against a moto S3 server.
DuckDB reads the remote product through the storage filesystem and holds no credential.
The routing of ``duckdb_filesystem`` is pinned in ``tests/unit/test_duckdb_bridge.py``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto.server import ThreadedMotoServer

import firecube
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreFilesystem
from tests.helpers.rows import table_row

_ACCESS_KEY, _SECRET_KEY = "AKIAFAKEACCESS0001", "fakeSecretKey/0002+abcdefghijklmnop"


@pytest.fixture
def s3_two_part_product(tmp_path: Path) -> Iterator[tuple[str, firecube.StorageDriverConfig]]:
    """Two Parquet parts under s3://consolidate-bucket/prod/ on a moto server."""
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id=_ACCESS_KEY,
        aws_secret_access_key=_SECRET_KEY,
    )
    client.create_bucket(Bucket="consolidate-bucket")
    for name, values in (("part-0", [1, 2]), ("part-1", [3])):
        local = tmp_path / f"{name}.parquet"
        pq.write_table(pa.table({"a": values}), local)
        client.upload_file(str(local), "consolidate-bucket", f"prod/{name}.parquet")
    driver = firecube.StorageDriverConfig.from_options(
        endpoint_url=endpoint, access_key=_ACCESS_KEY, secret_key=_SECRET_KEY, region="us-east-1"
    )
    try:
        yield "s3://consolidate-bucket/prod", driver
    finally:
        server.stop()


def _consolidate_recording(
    monkeypatch: pytest.MonkeyPatch,
    uri: str,
    driver: object,
    out: Path,
    before_copy: Callable[[duckdb.DuckDBPyConnection], None] | None = None,
) -> list[tuple[str, object]]:
    """Run consolidate and return every (query text, parameters) the connection received.

    `before_copy` receives the real connection just before the COPY statement runs.
    """
    seen: list[tuple[str, object]] = []
    real_connect = duckdb.connect

    class Recorder:
        def __init__(self, con: object) -> None:
            self._con = con

        def execute(self, query: object, *args: object, **kwargs: object) -> object:
            seen.append((str(query), (args, kwargs)))
            if before_copy is not None and "COPY" in str(query).upper():
                before_copy(self._con)  # type: ignore[arg-type]
            return self._con.execute(query, *args, **kwargs)  # type: ignore[attr-defined]

        def __getattr__(self, name: str) -> object:
            return getattr(self._con, name)

    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: Recorder(real_connect(*a, **k)))
    with firecube.open_product(uri, format="parquet", driver=driver, require_label=False) as p:  # type: ignore[arg-type]
        p.parquet.consolidate(output=out.as_uri())
    return seen


@pytest.mark.integration
@pytest.mark.parametrize("driver_name", ["obstore", "fsspec"])
def test_consolidate_local_product_writes_rows_of_both_parts_under_each_driver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver_name: str
) -> None:
    listed_by: list[str] = []
    for cls in (FsspecFilesystem, ObstoreFilesystem):

        def spy(self: Any, *args: Any, _real: Any = cls.find, **kwargs: Any) -> Any:
            listed_by.append(type(self).__name__)
            return _real(self, *args, **kwargs)

        monkeypatch.setattr(cls, "find", spy)

    src, out = tmp_path / "prod", tmp_path / "out.parquet"
    src.mkdir()
    for name, values in (("part-0", [1, 2]), ("part-1", [3])):
        pq.write_table(pa.table({"a": values}), src / f"{name}.parquet")
    driver = firecube.StorageDriverConfig.from_options(driver=driver_name)  # type: ignore[arg-type]
    with firecube.open_product(
        src.as_uri(), format="parquet", driver=driver, require_label=False
    ) as p:
        p.parquet.consolidate(output=out.as_uri())
    assert sorted(pq.read_table(out).column("a").to_pylist()) == [1, 2, 3]
    expected = {"obstore": "ObstoreFilesystem", "fsspec": "FsspecFilesystem"}[driver_name]
    assert listed_by
    assert set(listed_by) == {expected}


@pytest.mark.integration
@pytest.mark.s3
def test_consolidate_s3_product_writes_rows_of_both_parts(
    s3_two_part_product: tuple[str, object], tmp_path: Path
) -> None:
    uri, driver = s3_two_part_product
    out = tmp_path / "out.parquet"
    with firecube.open_product(uri, format="parquet", driver=driver, require_label=False) as p:  # type: ignore[arg-type]
        p.parquet.consolidate(output=out.as_uri())
    assert sorted(pq.read_table(out).column("a").to_pylist()) == [1, 2, 3]


@pytest.mark.integration
@pytest.mark.s3
def test_consolidate_s3_keeps_credentials_out_of_statements(
    s3_two_part_product: tuple[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    subtests: Any,
) -> None:
    uri, driver = s3_two_part_product
    seen = _consolidate_recording(monkeypatch, uri, driver, tmp_path / "out.parquet")
    assert seen
    for i, (query, params) in enumerate(seen):
        with table_row(subtests, f"{i}:{query[:40]}", tmp_path):
            assert _ACCESS_KEY not in query and _SECRET_KEY not in query, query
            assert _ACCESS_KEY not in repr(params) and _SECRET_KEY not in repr(params), query


@pytest.mark.integration
@pytest.mark.s3
def test_consolidate_s3_runs_no_install_load_or_s3_settings(
    s3_two_part_product: tuple[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    subtests: Any,
) -> None:
    uri, driver = s3_two_part_product
    seen = _consolidate_recording(monkeypatch, uri, driver, tmp_path / "out.parquet")
    assert seen
    for i, (query, _) in enumerate(seen):
        for j, statement in enumerate(query.split(";")):
            with table_row(subtests, f"{i}.{j}:{statement.strip()[:40]}", tmp_path):
                head = statement.strip().upper()
                assert not head.startswith(("INSTALL", "LOAD")), query
                assert not re.search(r'\bSET\s+"?S3_', head), query


@pytest.mark.integration
@pytest.mark.s3
def test_consolidate_s3_leaves_duckdb_without_credentials(
    s3_two_part_product: tuple[str, object], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri, driver = s3_two_part_product
    probed: list[tuple[list[tuple[Any, ...]], str]] = []

    def probe(con: duckdb.DuckDBPyConnection) -> None:
        secrets = con.execute("SELECT * FROM duckdb_secrets()").fetchall()
        with pytest.raises(duckdb.CatalogException, match="s3_secret_access_key") as missing:
            con.execute("SELECT current_setting('s3_secret_access_key')")
        probed.append((secrets, str(missing.value)))

    out = tmp_path / "out.parquet"
    _consolidate_recording(monkeypatch, uri, driver, out, before_copy=probe)

    assert sorted(pq.read_table(out).column("a").to_pylist()) == [1, 2, 3]
    assert len(probed) == 1
    secrets, error = probed[0]
    assert secrets == []
    assert _SECRET_KEY not in error


@pytest.mark.integration
@pytest.mark.s3
def test_consolidate_s3_bucket_root_writes_rows_of_the_parts_in_the_bucket(
    s3_two_part_product: tuple[str, Any], tmp_path: Path
) -> None:
    _, driver = s3_two_part_product
    client = boto3.client(
        "s3",
        endpoint_url=driver.endpoint_url,
        region_name="us-east-1",
        aws_access_key_id=_ACCESS_KEY,
        aws_secret_access_key=_SECRET_KEY,
    )
    client.create_bucket(Bucket="root-bucket")
    local = tmp_path / "root-part.parquet"
    pq.write_table(pa.table({"a": [7, 8]}), local)
    client.upload_file(str(local), "root-bucket", "part0.parquet")
    out = tmp_path / "out.parquet"
    with firecube.open_product(
        "s3://root-bucket", format="parquet", driver=driver, require_label=False
    ) as p:
        p.parquet.consolidate(output=out.as_uri())
    assert sorted(pq.read_table(out).column("a").to_pylist()) == [7, 8]


@pytest.mark.integration
@pytest.mark.s3
def test_validate_s3_bucket_root_lists_the_part_in_the_bucket(
    s3_two_part_product: tuple[str, Any], tmp_path: Path
) -> None:
    _, driver = s3_two_part_product
    client = boto3.client(
        "s3",
        endpoint_url=driver.endpoint_url,
        region_name="us-east-1",
        aws_access_key_id=_ACCESS_KEY,
        aws_secret_access_key=_SECRET_KEY,
    )
    client.create_bucket(Bucket="validate-root-bucket")
    local = tmp_path / "root-part.parquet"
    pq.write_table(pa.table({"a": [7, 8]}), local)
    client.upload_file(str(local), "validate-root-bucket", "part0.parquet")
    with firecube.open_product(
        "s3://validate-root-bucket", format="parquet", driver=driver, require_label=False
    ) as p:
        check = p.parquet.validate()
    assert (check.exists, check.files_checked, check.invalid_files) == (True, 1, ())


@pytest.mark.integration
@pytest.mark.s3
@pytest.mark.parametrize(
    ("prefix", "keys"),
    [
        ("prod.parquet", ("prod.parquet/part-0.parquet", "prod.parquet/part-1.parquet")),
        ("grouped", ("grouped/g=a/part-0.parquet", "grouped/g=b/part-1.parquet")),
    ],
    ids=["prefix_named_parquet", "parts_under_two_group_prefixes"],
)
def test_consolidate_s3_product_with_unusual_layout_writes_rows_of_both_parts(
    s3_two_part_product: tuple[str, Any], tmp_path: Path, prefix: str, keys: tuple[str, str]
) -> None:
    _, driver = s3_two_part_product
    client = boto3.client(
        "s3",
        endpoint_url=driver.endpoint_url,
        region_name="us-east-1",
        aws_access_key_id=_ACCESS_KEY,
        aws_secret_access_key=_SECRET_KEY,
    )
    for source, key in zip(("prod/part-0.parquet", "prod/part-1.parquet"), keys, strict=True):
        client.copy_object(
            Bucket="consolidate-bucket",
            Key=key,
            CopySource={"Bucket": "consolidate-bucket", "Key": source},
        )
    out = tmp_path / "out.parquet"
    uri = f"s3://consolidate-bucket/{prefix}"
    with firecube.open_product(uri, format="parquet", driver=driver, require_label=False) as p:
        p.parquet.consolidate(output=out.as_uri())
    assert sorted(pq.read_table(out).column("a").to_pylist()) == [1, 2, 3]
