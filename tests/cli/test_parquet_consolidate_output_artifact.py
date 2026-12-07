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
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from firecube.cli.main import cli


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
    assert pq.read_table(out).equals(pq.read_table(src / "part.parquet"))
    assert not [p for p in tmp_path.rglob("*") if "%" in p.name]


@pytest.mark.contract
def test_parquet_consolidate_refuses_unknown_codec_before_running_sql(
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executed: list[str] = []
    real_connect = duckdb.connect

    class Recorder:
        def __init__(self, con) -> None:
            self._con = con

        def execute(self, query, *args, **kwargs):
            executed.append(str(query))
            return self._con.execute(query, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._con, name)

    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: Recorder(real_connect(*a, **k)))
    root = tmp_path_factory.mktemp("work")
    src = root / "src"
    src.mkdir()
    _write_parquet(src / "part.parquet")

    ok = _invoke_consolidate(
        ["-t", f"file://{src}", "-o", f"file://{root / 'ok.parquet'}", "--codec", "snappy"]
    )
    assert ok.exit_code == 0, ok.output
    assert any("COPY" in q and "'snappy'" in q for q in executed), executed

    executed.clear()
    bad = "zstd'); SELECT 1; --"
    out = root / "bad.parquet"
    result = _invoke_consolidate(["-t", f"file://{src}", "-o", f"file://{out}", "--codec", bad])

    assert result.exit_code != 0, result.output
    assert not executed, executed
    assert not out.exists()
    message = result.output.replace(str(root), "")
    assert "codec" in message.lower() or bad in message, message
