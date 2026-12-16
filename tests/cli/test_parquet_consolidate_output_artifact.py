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

import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import firecube
from firecube.cli.main import cli
from firecube.core.errors import ConfigurationError, StorageError


def _write_parquet(path: Path) -> None:
    pq.write_table(pa.table({"a": [1, 2, 3]}), path)


def _invoke_consolidate(args: list[str]):
    return CliRunner().invoke(cli, ["parquet", "consolidate", *args])


def test_file_uri_input_no_storage_flags_and_file_uri_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    input_path = tmp_path / "input.parquet"
    _write_parquet(input_path)
    monkeypatch.chdir(tmp_path)

    output_path = tmp_path / "out.parquet"
    result = _invoke_consolidate(
        ["-t", input_path.as_uri(), "-o", output_path.as_uri(), "--codec", "snappy"]
    )

    assert result.exit_code == 0, result.output
    assert "Missing option" not in result.output
    assert "Traceback" not in result.output

    assert output_path.exists()
    payload = json.loads(result.output[result.output.index("{") :])
    assert payload["status"] == "success"
    assert payload["output"] == str(output_path.resolve())


@pytest.mark.contract
def test_parquet_consolidate_writes_output_to_the_literal_path(tmp_path: Path) -> None:
    src, out = tmp_path / "in'put", tmp_path / "sp ace'q" / "out.parquet"
    src.mkdir()
    out.parent.mkdir()
    _write_parquet(src / "part.parquet")
    result = _invoke_consolidate(["-t", f"file://{src}", "-o", f"file://{out}"])
    assert result.exit_code == 0, result.output
    produced, expected = pq.read_table(out), pq.read_table(src / "part.parquet")
    assert produced.schema.names == expected.schema.names
    assert [f.type for f in produced.schema] == [f.type for f in expected.schema]
    assert produced.to_pylist() == expected.to_pylist()
    assert not [p for p in tmp_path.rglob("*") if "%" in p.name]


@pytest.mark.contract
def test_parquet_consolidate_keeps_null_values_in_the_output(tmp_path: Path) -> None:
    src, out = tmp_path / "src", tmp_path / "out.parquet"
    src.mkdir()
    pq.write_table(pa.table({"a": pa.array([1, None, 3], type=pa.int64())}), src / "part.parquet")
    result = _invoke_consolidate(["-t", f"file://{src}", "-o", f"file://{out}"])
    assert result.exit_code == 0, result.output
    assert pq.read_table(out).column("a").to_pylist() == [1, None, 3]


@pytest.mark.contract
def test_parquet_consolidate_writes_the_codec_and_refuses_unknown_codec_before_connecting(
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connects: list[object] = []
    real_connect = duckdb.connect

    def recording_connect(*args, **kwargs):
        connects.append(args)
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(duckdb, "connect", recording_connect)
    root = tmp_path_factory.mktemp("work")
    src = root / "src"
    src.mkdir()
    _write_parquet(src / "part.parquet")

    ok = _invoke_consolidate(
        ["-t", f"file://{src}", "-o", f"file://{root / 'ok.parquet'}", "--codec", "gzip"]
    )
    assert ok.exit_code == 0, ok.output
    written = pq.ParquetFile(root / "ok.parquet").metadata.row_group(0).column(0).compression
    assert written == "GZIP"

    connects.clear()
    bad = "zstd'); SELECT 1; --"
    out = root / "bad.parquet"
    result = _invoke_consolidate(["-t", f"file://{src}", "-o", f"file://{out}", "--codec", bad])

    assert result.exit_code != 0, result.output
    assert not connects, connects
    assert not out.exists()
    message = result.output.replace(str(root), "")
    assert "codec" in message.lower() or bad in message, message


class _CopyProbe:
    """Keeps the real connections and what a sibling read and the settings look like at the COPY."""

    def __init__(self, sibling: Path) -> None:
        self.sibling = sibling
        self.connections: list[duckdb.DuckDBPyConnection] = []
        self.fail_copy = False
        self.at_copy: dict[str, object] = {}

    def assert_all_closed(self, subtests: Any) -> None:
        assert self.connections
        for i, con in enumerate(self.connections):
            with (
                subtests.test(msg=f"connection {i}"),
                pytest.raises(duckdb.ConnectionException, match="already closed"),
            ):
                con.execute("SELECT 1")


@pytest.fixture
def copy_probe(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _CopyProbe:
    probe = _CopyProbe(tmp_path / "sibling.parquet")
    _write_parquet(probe.sibling)
    real_connect = duckdb.connect

    class Recorder:
        def __init__(self, con) -> None:
            self._con = con

        def execute(self, query, *args, **kwargs):
            if "COPY" in str(query):
                if probe.fail_copy:
                    raise duckdb.IOException("injected write failure")
                for name in ("lock_configuration", "enable_external_access"):
                    row = self._con.execute(f"SELECT current_setting('{name}')").fetchone()
                    probe.at_copy[name] = row[0]
                try:
                    rows = self._con.execute(
                        "SELECT * FROM read_parquet(?)", [str(probe.sibling)]
                    ).fetchall()
                    probe.at_copy["sibling_read"] = rows
                except duckdb.Error as exc:
                    probe.at_copy["sibling_read"] = exc
            return self._con.execute(query, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._con, name)

    def connect(*a, **k):
        con = real_connect(*a, **k)
        probe.connections.append(con)
        return Recorder(con)

    monkeypatch.setattr(duckdb, "connect", connect)
    return probe


def _consolidate(source: Path, out: Path) -> None:
    with firecube.open_product(source.as_uri(), format="parquet", require_label=False) as product:
        product.parquet.consolidate(output=out.as_uri())


def _directory_product(tmp_path: Path) -> Path:
    src = tmp_path / "product"
    src.mkdir()
    _write_parquet(src / "part.parquet")
    return src


@pytest.mark.contract
def test_parquet_consolidate_closes_the_connection_on_success(
    tmp_path: Path, copy_probe: _CopyProbe, subtests: Any
) -> None:
    src = _directory_product(tmp_path)
    with firecube.open_product(src.as_uri(), format="parquet", require_label=False) as product:
        product.parquet.consolidate(output=(tmp_path / "out.parquet").as_uri())
    copy_probe.assert_all_closed(subtests)


@pytest.mark.contract
def test_parquet_consolidate_closes_the_connection_when_the_write_fails(
    tmp_path: Path, copy_probe: _CopyProbe, subtests: Any
) -> None:
    src = _directory_product(tmp_path)
    copy_probe.fail_copy = True
    with (
        firecube.open_product(src.as_uri(), format="parquet", require_label=False) as product,
        pytest.raises(StorageError, match="injected write failure"),
    ):
        product.parquet.consolidate(output=(tmp_path / "out.parquet").as_uri())
    copy_probe.assert_all_closed(subtests)


@pytest.mark.contract
def test_parquet_consolidate_locks_the_connection_before_the_copy(
    tmp_path: Path, copy_probe: _CopyProbe
) -> None:
    _consolidate(_directory_product(tmp_path), tmp_path / "out.parquet")
    assert str(copy_probe.at_copy["lock_configuration"]).lower() in {"true", "1"}
    assert str(copy_probe.at_copy["enable_external_access"]).lower() in {"false", "0"}


@pytest.mark.contract
@pytest.mark.parametrize("single_file", [False, True], ids=["directory", "single_file"])
def test_parquet_consolidate_cannot_read_a_file_beside_the_product(
    tmp_path: Path, copy_probe: _CopyProbe, single_file: bool
) -> None:
    src = tmp_path / "one.parquet"
    if single_file:
        _write_parquet(src)
    else:
        src = _directory_product(tmp_path)
    out = tmp_path / "out.parquet"
    _consolidate(src, out)
    outcome = copy_probe.at_copy["sibling_read"]
    assert isinstance(outcome, (duckdb.PermissionException, duckdb.IOException)), outcome
    assert pq.read_table(out).column("a").to_pylist() == [1, 2, 3]


def _rows(path: Path) -> list[int]:
    return sorted(pq.read_table(path).column("a").to_pylist())


def test_consolidate_reads_parts_in_group_subdirectories(tmp_path: Path) -> None:
    src = tmp_path / "product"
    for group, values in (("g=a", [1, 2]), ("g=b", [3, 4])):
        (src / group).mkdir(parents=True)
        pq.write_table(pa.table({"a": values}), src / group / "part.parquet")
    out = tmp_path / "out.parquet"
    _consolidate(src, out)
    assert _rows(out) == [1, 2, 3, 4]


def test_second_consolidation_does_not_read_an_output_inside_the_product(tmp_path: Path) -> None:
    src = _directory_product(tmp_path)
    out = src / "consolidated.parquet"
    _consolidate(src, out)
    assert _rows(out) == [1, 2, 3]
    pq.write_table(pa.table({"a": [4, 5]}), src / "part2.parquet")
    _consolidate(src, out)
    assert _rows(out) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("name", ["part0.parquet", "consolidated.parquet"])
def test_consolidate_refuses_an_unstamped_output_inside_the_product_and_changes_nothing(
    tmp_path: Path, name: str
) -> None:
    src = tmp_path / "product"
    src.mkdir()
    pq.write_table(pa.table({"a": [1, 2]}), src / "part0.parquet")
    pq.write_table(pa.table({"a": [3]}), src / "part1.parquet")
    pq.write_table(pa.table({"a": [9]}), src / "consolidated.parquet")
    before = {p.name: p.read_bytes() for p in src.iterdir()}
    with pytest.raises(ConfigurationError, match=re.escape(name)):
        _consolidate(src, src / name)
    assert {p.name: p.read_bytes() for p in src.iterdir()} == before


def test_consolidate_stamps_the_output_footer_with_the_consolidation_key(tmp_path: Path) -> None:
    out = tmp_path / "out.parquet"
    _consolidate(_directory_product(tmp_path), out)
    assert pq.read_metadata(out).metadata[b"firecube.consolidation"] == b"1"


def test_consolidate_refuses_a_symlink_output_to_an_unstamped_file_outside_the_product(
    tmp_path: Path,
) -> None:
    src = _directory_product(tmp_path)
    target = tmp_path / "elsewhere.parquet"
    pq.write_table(pa.table({"a": [9]}), target)
    (src / "consolidated.parquet").symlink_to(target)
    before = target.read_bytes()
    with pytest.raises(ConfigurationError, match=r"consolidated\.parquet"):
        _consolidate(src, src / "consolidated.parquet")
    assert target.read_bytes() == before
    assert (src / "consolidated.parquet").is_symlink()


def test_consolidate_names_the_output_path_when_its_footer_cannot_be_read(tmp_path: Path) -> None:
    src = _directory_product(tmp_path)
    out = src / "junk.parquet"
    out.write_bytes(b"")
    with pytest.raises(StorageError, match=r"junk\.parquet"):
        _consolidate(src, out)
    assert out.read_bytes() == b""


def test_consolidate_accepts_a_product_directory_with_a_bracket_in_its_name(tmp_path: Path) -> None:
    src = tmp_path / "prod[1]"
    src.mkdir()
    _write_parquet(src / "part.parquet")
    out = tmp_path / "out.parquet"
    with firecube.open_product(f"file://{src}", format="parquet", require_label=False) as product:
        product.parquet.consolidate(output=out.as_uri())
    assert _rows(out) == [1, 2, 3]


def test_consolidate_does_not_write_through_a_symlink_named_tmp_output(tmp_path: Path) -> None:
    src = _directory_product(tmp_path)
    out = tmp_path / "out.parquet"
    pq.write_table(pa.table({"a": [9]}), out)
    victim = tmp_path / "victim.txt"
    victim.write_bytes(b"keep me")
    (tmp_path / "tmp_out.parquet").symlink_to(victim)
    _consolidate(src, out)
    assert victim.read_bytes() == b"keep me"
    assert out.is_file() and not out.is_symlink()
    assert _rows(out) == [1, 2, 3]


def test_consolidate_creates_a_missing_output_parent_directory(tmp_path: Path) -> None:
    src = _directory_product(tmp_path)
    out = tmp_path / "new" / "deeper" / "out.parquet"
    _consolidate(src, out)
    assert _rows(out) == [1, 2, 3]


@pytest.mark.parametrize("fail", [False, True], ids=["success", "failed_write"])
def test_consolidate_leaves_no_created_directory_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail: bool
) -> None:
    src = _directory_product(tmp_path)
    scratch_root = tmp_path / "scratch_root"
    out_dir = tmp_path / "outdir"
    scratch_root.mkdir()
    out_dir.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch_root))
    if fail:
        real_connect = duckdb.connect

        class Failing:
            def __init__(self, con) -> None:
                self._con = con

            def execute(self, query, *args, **kwargs):
                if "COPY" in str(query):
                    raise duckdb.IOException("injected write failure")
                return self._con.execute(query, *args, **kwargs)

            def __getattr__(self, name):
                return getattr(self._con, name)

        monkeypatch.setattr(duckdb, "connect", lambda *a, **k: Failing(real_connect(*a, **k)))
        with pytest.raises(StorageError, match="injected write failure"):
            _consolidate(src, out_dir / "out.parquet")
    else:
        _consolidate(src, out_dir / "out.parquet")
    assert [p for p in scratch_root.rglob("*") if p.is_dir()] == []
    assert [p.name for p in out_dir.iterdir() if p.is_dir()] == []


def test_consolidate_fails_visibly_when_the_scratch_directory_cannot_be_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _directory_product(tmp_path)
    scratch_root = tmp_path / "scratch_root"
    out_dir = tmp_path / "outdir"
    scratch_root.mkdir()
    out_dir.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch_root))
    real_rmdir = os.rmdir

    def rmdir_refusing_created_directories(path: object, *args: object, **kwargs: object) -> None:
        if Path(os.fsdecode(path)).parent in (scratch_root, out_dir):  # type: ignore[arg-type]
            raise OSError("injected: cannot remove directory")
        real_rmdir(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "rmdir", rmdir_refusing_created_directories)
    with pytest.raises(StorageError, match="could not remove the directories") as raised:
        _consolidate(src, out_dir / "out.parquet")
    monkeypatch.undo()
    left = [p for d in (scratch_root, out_dir) for p in d.iterdir() if p.is_dir()]
    assert left, "the injected failure must leave a directory behind"
    assert _rows(out_dir / "out.parquet") == [1, 2, 3]
    assert all(str(p) in str(raised.value) for p in left), (left, str(raised.value))
