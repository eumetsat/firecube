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

import dataclasses
import io
import json
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import firecube
from firecube._api.parquet import ParquetFileIssue
from firecube.cli.main import cli
from firecube.core.errors import ConfigurationError, StorageError
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri


def _write_parquet(path: Path) -> None:
    pq.write_table(pa.table({"a": [1, 2, 3]}), path)


def _invoke_validate(args: list[str]):
    return CliRunner().invoke(cli, ["parquet", "validate", *args])


def test_file_uri_no_storage_flags(tmp_path: Path) -> None:
    parquet_path = tmp_path / "x.parquet"
    _write_parquet(parquet_path)

    result = _invoke_validate(["-t", parquet_path.as_uri()])

    assert result.exit_code == 0
    assert "Missing option" not in result.output
    assert "Traceback" not in result.output
    payload = json.loads(result.output)
    assert payload["valid"] is True
    assert payload["files_checked"] == 1


def test_s3_uri_infers_storage_type(monkeypatch: Any) -> None:
    observed: dict[str, str] = {}
    touched: set[str] = set()
    sink = io.BytesIO()
    pq.write_table(pa.table({"a": [1, 2, 3]}), sink)
    content = sink.getvalue()

    class FakeFS:
        def exists(self, uri: StorageUri) -> bool:
            touched.add(uri.to_str())
            return True

        def isdir(self, uri: StorageUri) -> bool:
            touched.add(uri.to_str())
            return False

        def find(self, uri: StorageUri) -> list[StorageUri]:
            touched.add(uri.to_str())
            return [uri]

        def info(self, uri: StorageUri) -> dict[str, Any]:
            touched.add(uri.to_str())
            return {"size": len(content), "type": "file"}

        def open(self, uri: StorageUri, mode: str = "rb") -> io.BytesIO:
            assert mode == "rb"
            touched.add(uri.to_str())
            observed["open_uri"] = uri.to_str()
            return io.BytesIO(content)

    def fake_fs(self: StorageSession) -> FakeFS:
        observed["session_product_uri"] = self.product.product_uri.to_str()
        observed["session_protocol"] = self.product.product_uri.protocol
        observed["session_driver"] = self.driver.driver
        return FakeFS()

    monkeypatch.setattr(StorageSession, "fs", fake_fs)
    monkeypatch.setattr("firecube.core.product.open._recorded_label", lambda *a, **k: None)

    result = _invoke_validate(["-t", "s3://bucket/x.parquet"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["valid"] is True
    assert payload["files_checked"] == 1
    assert payload["resolved"]["store_uri"] == "s3://bucket/x.parquet"
    assert observed == {
        "session_product_uri": "s3://bucket/x.parquet",
        "session_protocol": "s3",
        "session_driver": "fsspec",
        "open_uri": "s3://bucket/x.parquet",
    }
    assert touched == {"s3://bucket/x.parquet"}


def test_invalid_product_exits_1(tmp_path: Path) -> None:
    (tmp_path / "bad.parquet").write_bytes(b"not a parquet file")

    result = _invoke_validate(["-t", tmp_path.as_uri()])

    assert json.loads(result.output)["valid"] is False
    assert result.exit_code == 1, result.output


@pytest.mark.parametrize("name", ["absent", "absent.parquet"])
def test_missing_product_exits_4(tmp_path: Path, name: str) -> None:
    result = _invoke_validate(["-t", (tmp_path / name).as_uri()])

    assert result.exit_code == 4, result.output
    assert "Traceback" not in result.output


def test_coherence_mismatch_rejected(tmp_path: Path) -> None:
    parquet_path = tmp_path / "x.parquet"
    _write_parquet(parquet_path)

    result = _invoke_validate(
        [
            "-t",
            parquet_path.as_uri(),
            "--storage-type",
            "s3",
            "--storage-driver",
            "fsspec",
        ]
    )

    assert result.exit_code == 2
    assert "incompatible" in result.output
    assert "Traceback" not in result.output


@pytest.mark.contract
def test_validate_method_reports_each_invalid_file(tmp_path: Path) -> None:
    _write_parquet(tmp_path / "good.parquet")
    (tmp_path / "bad.parquet").write_bytes(b"not a parquet file")
    with firecube.open_product(tmp_path.as_uri(), format="parquet", require_label=False) as p:
        result = p.parquet.validate()

    assert (result.exists, result.files_checked, result.is_valid) == (True, 2, False)
    assert result.invalid_files == (
        ParquetFileIssue((tmp_path / "bad.parquet").as_uri(), "Missing PAR1 header"),
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.exists = False  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.invalid_files[0].reason = ""  # type: ignore[misc]


@pytest.mark.contract
def test_validate_rejects_a_file_with_magic_bytes_and_no_footer(tmp_path: Path) -> None:
    bad = tmp_path / "zeros.parquet"
    bad.write_bytes(b"PAR1" + bytes(64) + b"PAR1")
    with firecube.open_product(bad.as_uri(), format="parquet", require_label=False) as p:
        result = p.parquet.validate()

    assert result.is_valid is False
    assert result.files_checked == 1
    assert [i.path for i in result.invalid_files] == [bad.as_uri()]
    assert result.invalid_files[0].reason.strip()


@pytest.mark.contract
def test_validate_raises_storage_error_when_the_listing_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_parquet(tmp_path / "a.parquet")
    with firecube.open_product(tmp_path.as_uri(), format="parquet", require_label=False) as p:

        def failing_find(*args: Any, **kwargs: Any) -> list[StorageUri]:
            raise OSError("listing denied")

        monkeypatch.setattr(type(p._core_handle().session.fs()), "find", failing_find)
        with pytest.raises(StorageError, match="listing denied"):
            p.parquet.validate()


@pytest.mark.contract
def test_validate_reports_an_empty_parquet_named_directory_as_no_files(tmp_path: Path) -> None:
    empty = tmp_path / "x.parquet"
    empty.mkdir()
    with firecube.open_product(empty.as_uri(), format="parquet", require_label=False) as p:
        result = p.parquet.validate()

    assert (result.exists, result.files_checked, result.invalid_files) == (True, 0, ())
    assert result.is_valid is False


@pytest.mark.contract
def test_consolidate_method_writes_one_file_and_refuses_before_sql(tmp_path, monkeypatch):
    src, out = tmp_path / "src", tmp_path / "out.parquet"
    src.mkdir()
    _write_parquet(src / "a.parquet")
    _write_parquet(src / "b.parquet")
    with firecube.open_product(src.as_uri(), format="parquet", require_label=False) as p:
        done = p.parquet.consolidate(output=out.as_uri(), codec="ZSTD")
        monkeypatch.setattr(duckdb, "connect", lambda *a, **k: pytest.fail("SQL was reached"))
        with pytest.raises(ConfigurationError, match="Unknown Parquet codec 'rar'"):
            p.parquet.consolidate(output=out.with_name("x.parquet").as_uri(), codec="rar")
        with pytest.raises(ConfigurationError, match="file:// output"):
            p.parquet.consolidate(output=f"memory://{tmp_path}/mem.parquet")

    assert (done.source, done.output) == (src.as_uri(), str(out))
    assert pq.read_table(out).num_rows == 6
    assert sorted(f.name for f in tmp_path.iterdir()) == ["out.parquet", "src"]
    with pytest.raises(dataclasses.FrozenInstanceError):
        done.output = ""  # type: ignore[misc]


@pytest.mark.contract
def test_consolidate_refuses_a_codec_that_is_not_a_string(tmp_path: Path) -> None:
    _write_parquet(tmp_path / "a.parquet")
    with (
        firecube.open_product(tmp_path.as_uri(), format="parquet", require_label=False) as p,
        pytest.raises(ConfigurationError, match="codec"),
    ):
        p.parquet.consolidate(output=(tmp_path / "o.parquet").as_uri(), codec=1)  # type: ignore[arg-type]


@pytest.mark.contract
@pytest.mark.parametrize(
    ("name", "kwargs"), [("validate", {}), ("consolidate", {"output": "file:///x"})]
)
def test_parquet_methods_refuse_a_zarr_product(tmp_path: Path, name: str, kwargs: Any) -> None:
    with (
        firecube.open_product(tmp_path.as_uri(), format="zarr", require_label=False) as p,
        pytest.raises(ConfigurationError, match=r"'parquet'.*'zarr'"),
    ):
        getattr(p.parquet, name)(**kwargs)
