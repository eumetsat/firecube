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

from pathlib import Path
from typing import Any

import click
import obstore.exceptions as obstore_errors
import pytest
from click.testing import CliRunner

from firecube.cli._errors import (  # pyright: ignore[reportMissingImports]
    MissingStorageDriverError,
    UnknownOptionError,
    classify,
    render,
)
from firecube.cli._exit_codes import ExitCode
from firecube.cli._recovery import _command
from firecube.cli.main import cli
from firecube.core.controlplane._wal_reader import WalReader
from firecube.core.errors import ConfigurationError, MissingProductNameError
from tests.helpers.rows import table_row
from tests.helpers.runs import unmark_store, write_intact_run


def test_cli_error_messages_and_exit_codes(subtests: Any, tmp_path: Path) -> None:
    with table_row(subtests, "unknown_option_error_message_and_type", tmp_path):
        err = UnknownOptionError("foo", "test_product", ["bar", "baz"])

        assert isinstance(err, click.BadParameter)
        msg = str(err)
        assert "foo" in msg
        assert "test_product" in msg
        assert "bar" in msg
        assert "baz" in msg

    with table_row(subtests, "missing_product_name_error_message_and_type", tmp_path):
        err = MissingProductNameError("test_product")

        assert isinstance(err, ConfigurationError)
        msg = render(err.args[0], click.Context(_command(("ingest",)), info_name="ingest"))
        assert "test_product" in msg
        assert "Option:  --product-name <name>" in msg
        assert "default_product_name" in msg
        assert "PRODUCT_NAME" in msg

    with table_row(subtests, "missing_storage_driver_error_message_and_type", tmp_path):
        err = MissingStorageDriverError("file:///tmp/x")

        assert isinstance(err, click.UsageError)
        msg = str(err)
        assert "file:///tmp/x" in msg
        assert "--storage-driver" in msg

    with table_row(subtests, "unknown_option_error_exit_code_2", tmp_path):
        runner = CliRunner()

        @click.command()
        def cmd() -> None:
            raise UnknownOptionError("foo", "test_product", ["bar"])

        result = runner.invoke(cmd)

        assert result.exit_code == 2

    with table_row(subtests, "missing_product_name_error_exit_code_2", tmp_path):
        assert classify(MissingProductNameError("test_product")) is ExitCode.USAGE


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(obstore_errors.GenericError, id="symptom_p23_n3-GenericError"),
        pytest.param(
            obstore_errors.PermissionDeniedError, id="symptom_p23_n3-PermissionDeniedError"
        ),
        pytest.param(obstore_errors.UnauthenticatedError, id="symptom_p23_n3-UnauthenticatedError"),
        pytest.param(obstore_errors.NotFoundError, id="symptom_p23_n3-NotFoundError"),
    ],
)
def test_obstore_storage_failure_reading_a_run_record_exits_4_not_70(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    store = tmp_path / "t.zarr"
    ingest = [
        "ingest", "direct_zarr_capable_test_plugin", "--input-data", tmp_path.as_uri(),
        "--write-mode", "direct", "--target", store.as_uri(), "--storage-type", "local",
        "--storage-driver", "fsspec", "--option", "no_progress=true",
        "--option", "resume_existing=true",
    ]  # fmt: skip
    first = CliRunner().invoke(cli, ingest)
    assert first.exit_code == 0, first.output
    write_intact_run(store, label="direct_zarr_capable_test_product", run_id="earlier-run")
    unmark_store(store)  # the next ingest reads every run record

    def failing_read(self: WalReader, uri: Any) -> bytes:
        raise error("planted obstore failure")

    monkeypatch.setattr(WalReader, "_read_run_json", failing_read)

    result = CliRunner().invoke(cli, ingest)

    assert result.exit_code == ExitCode.RUNTIME_ERROR == 4, (result.exit_code, result.output)
