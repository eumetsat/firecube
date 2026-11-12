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

"""Every CLI command that starts observability shuts it down again.

New file: no existing test runs CLI commands in one process and asserts the observability flag
(`tests/unit/test_otel_lifecycle.py` calls the functions directly).
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core import observability

pytestmark = pytest.mark.contract

# Each entry: the top-level command and its cheapest invocation. `uri` is an adopted store;
# `tmp` is a scratch directory.
COMMANDS: dict[str, Callable[[str, Path], list[str]]] = {
    "adopt": lambda uri, tmp: ["adopt", "--target", uri, "--product-name", "p", "--dry-run"],
    "ingest": lambda uri, tmp: [
        "ingest",
        "cli_test_plugin",
        *("--target", (tmp / "out.zarr").as_uri(), "--product-name", "q"),
        *("--storage-type", "local", "--storage-driver", "fsspec", "--write-mode", "direct"),
        *("--input-data", tmp.as_uri(), "--option", "allow_empty_source=true"),
    ],
    "zarr": lambda uri, tmp: ["zarr", "validate", "--help"],
    "snapshot": lambda uri, tmp: ["snapshot", "list", "--target", uri],
    "release": lambda uri, tmp: ["release", "list", "--target", uri],
    "archive": lambda uri, tmp: ["archive", "info", "--help"],
    "chunks": lambda uri, tmp: ["chunks", "list", "--target", uri],
    "advise": lambda uri, tmp: ["advise", "batch-size", "--help"],
    "parquet": lambda uri, tmp: ["parquet", "validate", "--help"],
    "catalog": lambda uri, tmp: [
        *("catalog", "intake", "cli_test_plugin", "--target", uri),
        *("--output", (tmp / "catalog.yaml").as_uri(), "--collection-id", "c"),
    ],
    "plugins": lambda uri, tmp: ["plugins", "list"],
}

# The remaining top-level commands, which do not start observability, with a probe that runs them.
NO_OBSERVABILITY: dict[str, Callable[[str, Path], list[str]]] = {
    "completion": lambda uri, tmp: ["completion", "bash"],
}


@pytest.fixture(autouse=True)
def _clean_observability() -> Iterator[None]:
    """Start and end every test with observability off and every logger as found.

    `configure_logging` replaces the root handlers and sets the level of the root logger and of
    named loggers such as `fsspec`, so every logger's level, handlers, propagation and disabled
    flag are put back.
    """
    loggers = [logging.getLogger(), *logging.root.manager.loggerDict.values()]
    saved = {
        logger: (logger.level, list(logger.handlers), logger.propagate, logger.disabled)
        for logger in loggers
        if isinstance(logger, logging.Logger)
    }
    observability.set_initialized(False)
    yield
    observability.set_initialized(False)
    for logger in [logging.getLogger(), *logging.root.manager.loggerDict.values()]:
        if isinstance(logger, logging.Logger):
            level, handlers, propagate, disabled = saved.get(
                logger, (logging.NOTSET, [], True, False)
            )
            logger.setLevel(level)
            logger.handlers[:] = handlers
            logger.propagate, logger.disabled = propagate, disabled


@pytest.fixture
def adopted_uri(tmp_path: Path) -> str:
    """The URI of a minimal local Zarr store that has been adopted as a product."""
    store = tmp_path / "p.zarr"
    zarr.open_group(str(store), mode="w").create_group("g1").create_array(
        "x", shape=(4,), dtype="i4", chunks=(4,)
    )
    result = CliRunner().invoke(
        cli, ["adopt", "--target", store.as_uri(), "--product-name", "p", "--yes-i-really-mean-it"]
    )
    assert result.exit_code == 0, result.output
    observability.set_initialized(False)
    return store.as_uri()


@pytest.mark.parametrize("command", COMMANDS)
def test_command_leaves_observability_shut_down(command: str, adopted_uri: str, tmp_path: Path):
    result = CliRunner().invoke(cli, COMMANDS[command](adopted_uri, tmp_path))

    assert result.exit_code == 0, result.output
    assert not observability.is_initialized()


def test_failing_command_leaves_observability_shut_down(adopted_uri: str):
    result = CliRunner().invoke(cli, ["zarr", "validate", "--target", adopted_uri, "--group", "no"])

    assert result.exit_code != 0 and "not found" in result.output
    assert not observability.is_initialized()


def test_covered_commands_are_the_commands_that_start_observability(
    adopted_uri: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A top-level command that starts observability but is not in `COMMANDS` fails here.

    Every registered command needs a probe that runs its callback; a command in neither dict fails
    the test, because a help invocation would not reach a leaf callback.
    """
    unprobed = set(cli.commands) - set(COMMANDS) - set(NO_OBSERVABILITY)
    assert not unprobed, f"add a callback-executing probe for {sorted(unprobed)} to a probe dict"
    started: list[str] = []
    monkeypatch.setattr(observability, "configure_tracing", started.append)
    started_by: set[str] = set()
    for name in cli.commands:
        probes = COMMANDS if name in COMMANDS else NO_OBSERVABILITY
        args = probes[name](adopted_uri, tmp_path)
        started.clear()
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == 0, f"{args}: {result.output}"
        if started:
            started_by.add(name)
        observability.set_initialized(False)

    assert started_by == set(COMMANDS)


def test_warning_of_a_later_command_reaches_that_commands_own_output(tmp_path: Path):
    """After `zarr upgrade` ran in this process, an append `ingest` must print its stale-image warning."""
    first, second = tmp_path / "first", tmp_path / "second"
    for directory, days in ((first, range(1, 4)), (second, range(4, 7))):
        directory.mkdir()
        for day in days:
            xr.Dataset(
                {"precipitation": (("time", "lat", "lon"), np.full((1, 10, 10), 1.0, "float32"))},
                coords={
                    "time": [np.datetime64(f"2024-01-{day:02d}", "ns")],
                    "lat": np.arange(10.0),
                    "lon": np.arange(10.0),
                },
            ).to_netcdf(directory / f"day{day}.nc", engine="h5netcdf")
    store = tmp_path / "p.zarr"
    xr.open_mfdataset(sorted(first.glob("*.nc")), engine="h5netcdf").load().chunk(
        {"time": 365, "lat": 10, "lon": 10}
    ).to_zarr(store, group="default", zarr_format=2, consolidated=True)
    target = ["--target", store.as_uri()]
    for setup in (
        ["adopt", *target, "--product-name", "p.zarr", "--yes-i-really-mean-it"],
        ["zarr", "upgrade", *target, "--yes-i-really-mean-it"],
    ):
        result = CliRunner().invoke(cli, setup)
        assert result.exit_code == 0, result.output

    append = ["ingest", "precip_daily", "--storage-type", "local", "--storage-driver", "fsspec"]
    append += ["--write-mode", "direct", "--input-data", second.as_uri()]
    append += ["--option", "resume_existing=true", "--option", "no_progress=true"]
    append += ["--product-name", "p.zarr", *target]
    result = CliRunner().invoke(cli, append)

    assert result.exit_code == 0, result.output
    assert "zarr metadata consolidate" in result.output
