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
import json
import warnings
from contextlib import nullcontext
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pytest
from click.testing import CliRunner

import firecube._api._plugin as plugin_module
import firecube.plugin_sdk as api
from firecube.cli._resolve import resolve_product_name
from firecube.cli.main import cli
from firecube.core.errors import ConfigurationError, MissingProductNameError
from firecube.plugin_sdk import IngestContext, IngestResult, OutputPaths
from tests.helpers.ledger import ledger_entries
from tests.helpers.storage import make_test_context

pytestmark = pytest.mark.contract


def _base_args(tmp_path: Path) -> list[str]:
    config = tmp_path / "config.toml"
    config.write_text("", encoding="utf-8")
    return [
        "--config-file",
        str(config),
        "ingest",
        "cli_test_plugin",
    ]


def _required_args(tmp_path: Path) -> list[str]:
    return [
        *_base_args(tmp_path),
        "--target",
        (tmp_path / "qa.zarr").as_uri(),
        "--product-name",
        "qa",
        "--storage-type",
        "local",
        "--storage-driver",
        "fsspec",
        "--write-mode",
        "direct",
    ]


def test_missing_required_ingest_flags_are_reported_together(tmp_path: Path) -> None:
    result = CliRunner().invoke(cli, _base_args(tmp_path))

    assert result.exit_code == 2, result.output
    assert "Invalid ingest configuration" in result.output
    assert "--target" in result.output
    assert "--write-mode" in result.output


def test_all_required_ingest_flags_reach_ingestor(tmp_path: Path) -> None:
    captured: dict[str, IngestContext] = {}

    def fake_run(self: Any, ctx: IngestContext) -> IngestResult:
        captured["ctx"] = ctx
        return IngestResult(
            outputs=OutputPaths(primary=str(ctx.target)),
            output_format=str(ctx.output_format),
        )

    args = _required_args(tmp_path)
    with patch("cli_test_plugin.CliTestIngestor.run", autospec=True, side_effect=fake_run):
        result = CliRunner().invoke(cli, [*args, "--option", "test_int=42"])

    assert result.exit_code == 0, result.output
    assert "ctx" in captured
    ctx = captured["ctx"]
    assert ctx.target == (tmp_path / "qa.zarr").as_uri()
    assert ctx.output_format == "zarr"
    assert ctx.options["test_int"] == 42
    assert ctx.execution.write_mode == "direct"
    assert "write_mode" not in ctx.options
    assert ctx.storage is not None
    assert ctx.storage.output is not None
    assert ctx.storage.output.product.product_name == "qa"
    assert ctx.storage.output.product.product_uri.to_str() == (tmp_path / "qa.zarr").as_uri()
    assert ctx.storage.output.driver.driver == "fsspec"


def test_unimplemented_time_encoding_is_rejected_before_writing(tmp_path: Path) -> None:
    args = _required_args(tmp_path)
    args[args.index("cli_test_plugin")] = "direct_zarr_capable_test_plugin"
    result = CliRunner().invoke(cli, [*args, "--option", "zarr_time_encoding=int64"])

    assert result.exit_code != 0, result.output
    assert "zarr_time_encoding is not implemented" in result.output
    assert not (tmp_path / "qa.zarr").exists()


@pytest.mark.parametrize(
    ("flag", "config", "expected"),
    [
        ("from_flag", "from_config", "from_flag"),
        (None, "from_config", "from_config"),
        (None, None, "cli_test_product"),
    ],
    ids=["flag-beats-config", "config-beats-plugin", "plugin-name-last"],
)
def test_product_name_order_is_flag_then_config_then_plugin(
    tmp_path: Path, flag: str | None, config: str | None, expected: str
) -> None:
    captured: dict[str, IngestContext] = {}

    def fake_run(self: Any, ctx: IngestContext) -> IngestResult:
        captured["ctx"] = ctx
        return IngestResult(outputs=OutputPaths(primary=str(ctx.target)), output_format="zarr")

    args = _required_args(tmp_path)
    i = args.index("--product-name")
    args[i : i + 2] = ["--product-name", flag] if flag else []
    if config:
        Path(args[1]).write_text(
            f'[plugins.cli_test_plugin]\ndefault_product_name = "{config}"\n', encoding="utf-8"
        )
    with patch("cli_test_plugin.CliTestIngestor.run", autospec=True, side_effect=fake_run):
        result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    storage = captured["ctx"].storage
    assert storage is not None and storage.output is not None
    assert storage.output.product.product_name == expected


def test_ingest_onto_a_store_labelled_otherwise_exits_2_and_writes_nothing(tmp_path: Path) -> None:
    source = tmp_path / "src"
    source.mkdir()
    args = [*_required_args(tmp_path), "--input-data", source.as_uri()]
    args += ["--option", "allow_empty_source=true"]
    store = tmp_path / "qa.zarr" / ".firecube"
    assert CliRunner().invoke(cli, args).exit_code == 0  # stamps the label `qa`
    stamp = (store / "product.json").read_bytes()
    runs = sorted(p.name for p in (store / "runs").iterdir())

    args[args.index("qa")] = "other"
    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 2, result.output
    assert "records the label 'qa'" in result.output
    assert (store / "product.json").read_bytes() == stamp
    assert sorted(p.name for p in (store / "runs").iterdir()) == runs


def test_empty_product_name_is_rejected_at_config_boundary(tmp_path: Path) -> None:
    args = _required_args(tmp_path)
    args[args.index("qa")] = ""

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 2, result.output
    assert "--product-name was provided but is empty" in result.output


@pytest.mark.parametrize(
    ("sources", "expected"),
    [
        (("f", "c", "p"), "f"),
        ((None, "c", "p"), "c"),
        ((None, None, "p"), "p"),
        (("", "c", "p"), ConfigurationError),
        ((None, None, None), MissingProductNameError),
    ],
)
def test_resolve_product_name_order_and_refusals(sources: Any, expected: Any) -> None:
    with pytest.raises(expected) if isinstance(expected, type) else nullcontext():
        assert resolve_product_name(*sources, plugin="plug") == expected


def test_unknown_option_key_reports_plugin_and_valid_keys(tmp_path: Path) -> None:
    result = CliRunner().invoke(
        cli,
        [*_required_args(tmp_path), "--option", "totally_unknown=1"],
    )

    assert result.exit_code == 2, result.output
    assert "totally_unknown" in result.output
    assert "cli_test_plugin" in result.output
    assert "Valid keys" in result.output
    assert "test_int" in result.output
    assert "test_str" in result.output
    assert "test_bool" in result.output


def test_output_format_flag_is_refused(tmp_path: Path) -> None:
    source = tmp_path / "src"
    source.mkdir()
    args = [*_required_args(tmp_path), "--input-data", source.as_uri()]
    result = CliRunner().invoke(
        cli, [*args, "--option", "allow_empty_source=true", "--output-format", "parquet"]
    )

    assert result.exit_code == 2, result.output
    assert not (tmp_path / "qa.zarr").exists()


def test_option_write_mode_is_refused(tmp_path: Path) -> None:
    result = CliRunner().invoke(cli, [*_required_args(tmp_path), "--option", "write_mode=staged"])

    assert result.exit_code == 2, result.output
    assert "write_mode" in result.output
    assert not (tmp_path / "qa.zarr").exists()


def test_option_dry_run_is_refused(tmp_path: Path) -> None:
    source = tmp_path / "src"
    source.mkdir()
    args = [*_required_args(tmp_path), "--input-data", source.as_uri()]
    result = CliRunner().invoke(
        cli, [*args, "--option", "allow_empty_source=true", "--option", "dry_run=true"]
    )

    assert result.exit_code == 2, result.output
    assert "dry_run" in result.output
    assert not (tmp_path / "qa.zarr").exists()


@pytest.mark.parametrize(
    ("target", "storage_type", "expected_substrings"),
    [
        ("file:///tmp/x.zarr", "s3", ["file", "s3"]),
        ("s3://bucket/x.zarr", "local", ["s3", "local"]),
        ("gs://bucket/x.zarr", "local", ["not supported", "unsupported"]),
    ],
)
def test_mismatch_target_and_storage_type_is_rejected(
    tmp_path: Path,
    target: str,
    storage_type: str,
    expected_substrings: list[str],
) -> None:
    """Regression guard: CLI rejects incoherent target URI scheme + --storage-type combinations at config-validation time (no I/O), with an informative error covering scheme and storage-type names (or the unsupported-scheme phrasing)."""
    args = [
        *_base_args(tmp_path),
        "--target",
        target,
        "--product-name",
        "qa",
        "--storage-type",
        storage_type,
        "--storage-driver",
        "fsspec",
        "--write-mode",
        "direct",
    ]

    result = CliRunner().invoke(cli, args)

    assert result.exit_code != 0, result.output
    output_lower = result.output.lower()
    is_unsupported_case = any("supported" in s for s in expected_substrings)
    if is_unsupported_case:
        assert any(s.lower() in output_lower for s in expected_substrings), result.output
    else:
        for substring in expected_substrings:
            assert substring.lower() in output_lower, result.output


def test_coherent_s3_target_and_s3_storage_type_passes_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Negative control for test_mismatch_target_and_storage_type_is_rejected: a coherent s3://+--storage-type s3 invocation passes URI/storage-type validation and reaches the (mocked) ingestor."""
    # Ingest reads the target's recorded label before `run`; no S3 here, so the read is stubbed.
    monkeypatch.setattr("firecube.core.product.open._recorded_label", lambda *a, **k: None)
    args = [
        *_base_args(tmp_path),
        "--target",
        "s3://bucket/qa.zarr",
        "--product-name",
        "qa",
        "--storage-type",
        "s3",
        "--storage-driver",
        "fsspec",
        "--write-mode",
        "direct",
    ]

    def fake_run(self: Any, ctx: IngestContext) -> IngestResult:
        return IngestResult(
            outputs=OutputPaths(primary=str(ctx.target)),
            output_format=str(ctx.output_format),
        )

    with patch("cli_test_plugin.CliTestIngestor.run", autospec=True, side_effect=fake_run):
        result = CliRunner().invoke(cli, args)

    assert "incompatible with --storage-type" not in result.output, result.output
    assert "is not supported" not in result.output, result.output
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("template", "declared"),
    [
        ("GenericZarrIngestor", "zarr"),
        ("DirectZarrIngestor", "zarr"),
        ("GenericParquetIngestor", "parquet"),
        ("GenericTensogramIngestor", "tensogram"),
    ],
)
def test_template_declares_its_output_format(template: str, declared: str) -> None:
    assert getattr(api, template).output_format == declared


_seen: list[api.ExecutionParams] = []


class _ParquetProbe(api.GenericParquetIngestor):
    PRODUCT_NAME = name = "probe"

    def discover_source_files(self, ctx: Any) -> list[str]:
        _seen.append(ctx.execution)
        return ["a"]

    def build_dataset(self, group: str, batch: Any, ctx: Any) -> pa.Table:
        return pa.table({"item": batch.items})


def test_manifest_records_the_class_output_format(tmp_path: Path) -> None:
    ctx = make_test_context(tmp_path, product="probe", format="parquet")
    ctx.output_format = None  # unset: the ingestor class decides
    result = _ParquetProbe().run(ctx)

    assert result.manifest is not None and result.manifest["output_format"] == "parquet"
    (entry,) = ledger_entries(tmp_path / "probe")  # the entry names the run's segments
    first = tmp_path / "probe" / ".firecube" / entry["run"]["dir"] / entry["run"]["segments"][0]
    started = json.loads(first.read_text().splitlines()[0])
    assert started["record"]["run"]["output_format"] == "parquet"


def test_sdk_context_hands_its_execution_params_to_the_plugin(tmp_path: Path) -> None:
    execution = api.ExecutionParams(write_mode="direct")
    _seen.clear()
    _ParquetProbe().run(
        make_test_context(tmp_path, product="probe", format="parquet", execution=execution)
    )

    assert _seen == [execution]


@pytest.mark.parametrize("show", ["ingest {} --show-options", "plugins describe {}"])
@pytest.mark.parametrize("key", [f.name for f in dataclasses.fields(api.ExecutionParams)])
def test_plugin_listings_name_no_execution_parameter(show: str, key: str) -> None:
    result = CliRunner().invoke(cli, show.format("direct_zarr_capable_test_plugin").split())

    assert result.exit_code == 0 and "pipeline_workers" in result.output, result.output
    assert key not in result.output


@pytest.mark.parametrize("hook", ["discovery", "batch"])
def test_plugin_hook_reading_write_mode_off_engine_config_gets_the_run_value_with_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hook: str
) -> None:
    source = tmp_path / "src"
    source.mkdir()
    seen = tmp_path / "seen.txt"
    monkeypatch.setenv("ENGINE_CONFIG_READ_OUT", str(seen))
    args = [*_required_args(tmp_path), "--input-data", source.as_uri()]
    args[args.index("cli_test_plugin")] = "engine_config_read_test_plugin"
    args[args.index("direct")] = "staged"
    if hook == "batch":  # skip the discovery read so the first read is in `_process_batch`
        monkeypatch.setattr(
            "engine_config_read_test_plugin.EngineConfigReadIngestor.discover_source_files",
            lambda self, ctx: ["a"],
        )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    assert "ctx.execution" not in result.output, result.output
    assert seen.read_text(encoding="utf-8").splitlines()[0] == f"{hook}=staged"
    moved = [w for w in caught if "ctx.execution.write_mode" in str(w.message)]
    assert moved, [str(w.message) for w in caught]
    assert issubclass(moved[0].category, DeprecationWarning)
    assert "v0.2.0" in str(moved[0].message)
    assert moved[0].filename.endswith("engine_config_read_test_plugin/__init__.py")


def test_plugin_config_table_write_mode_is_refused(tmp_path: Path) -> None:
    args = _required_args(tmp_path)
    Path(args[1]).write_text('[plugins.cli_test_plugin]\nwrite_mode = "staged"\n', encoding="utf-8")

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 2 and "write_mode" in result.output, result.output
    assert not (tmp_path / "qa.zarr").exists()


@pytest.mark.parametrize("last", [["slots", "--slot-size=200"], ["preallocate", "--dry-run"]])
def test_zarr_commands_hand_the_cli_write_mode_to_the_plugin_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, last: list[str]
) -> None:
    seen: list[str] = []
    real = plugin_module.configure_ingestor

    def recording(ingestor: Any, **kwargs: Any) -> Any:
        ctx = real(ingestor, **kwargs)
        seen.append(ctx.execution.write_mode)
        return ctx

    monkeypatch.setattr(plugin_module, "configure_ingestor", recording)
    argv = [
        *_base_args(tmp_path)[:2],
        "zarr",
        last[0],
        "direct_zarr_capable_test_plugin",
        *last[1:],
    ]
    argv += ["--target", (tmp_path / "s.zarr").as_uri(), "--write-mode", "direct"]

    result = CliRunner().invoke(cli, argv)

    assert result.exit_code == 0 and seen == ["direct"], result.output


@pytest.mark.parametrize(
    "option, must_say",
    [
        ("duckdb_threads=2", "duckdb_threads"),
        ("parquet_partition_by=x", "parquet_partition_by"),
    ],
)
def test_cli_refuses_removed_option_with_the_removal_message(
    tmp_path: Path, option: str, must_say: str
) -> None:
    result = CliRunner().invoke(cli, [*_required_args(tmp_path), "--option", option])

    assert result.exit_code == 2, result.output
    text = " ".join(result.output.split())
    assert "removed" in text
    assert must_say in text
    if option.startswith("duckdb_"):
        assert "DuckDB extension of plugins" in text
    assert not (tmp_path / "qa.zarr").exists()
