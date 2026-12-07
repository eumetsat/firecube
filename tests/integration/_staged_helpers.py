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

"""Shared helpers for staged-ingest integration tests.

Imported explicitly (this is NOT a conftest); each helper avoids re-implementing
the same subprocess wiring, S3 env plumbing, or manifest-parsing boilerplate.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import Any, ClassVar

import numpy as np
import pytest
from click.testing import CliRunner, Result

from firecube import open_product
from firecube.cli.main import cli
from firecube.ingestor.registry import loader
from firecube.plugin_sdk import (
    DirectZarrIngestor,
    IndexedWrite,
    IndexSpec,
    IntegerAxis,
    ItemInfo,
    ZarrArraySpec,
    ZarrGroupSpec,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
SYNTHETIC_PRECIP_SCRIPT = _REPO_ROOT / "tests" / "fixtures" / "gen_synthetic_precip_daily.py"


def generate_days(out_dir: Path, start_day: int, end_day: int) -> None:
    """Materialise synthetic daily precipitation files under ``out_dir``."""
    result = subprocess.run(
        [sys.executable, str(SYNTHETIC_PRECIP_SCRIPT), str(out_dir), str(start_day), str(end_day)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def firecube_command(*args: str) -> list[str]:
    """Build a ``firecube`` invocation via ``uv run``.

    Assumes the CLI and required fixture plugins are already installed in the
    test environment (see ``tests/conftest.py::pytest_sessionstart`` and
    ``AGENTS.md`` for setup steps). No per-invocation ``--with-editable`` is
    added — that would re-resolve editable installs on every test call.
    """
    return ["uv", "run", "firecube", *args]


def last_manifest(text: str) -> dict[str, Any]:
    """Extract the final ingestion manifest JSON emitted on stdout."""
    manifest_start = text.rfind('{\n  "plugin"')
    assert manifest_start >= 0, text
    payload = json.loads(text[manifest_start:])
    assert isinstance(payload, dict), payload
    return payload


def s3_env(
    endpoint: str,
    *,
    access_key: str,
    secret_key: str,
    region: str,
) -> dict[str, str]:
    """Compose the AWS + FIRECUBE env vars required by staged S3 ingests."""
    return {
        **os.environ,
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_DEFAULT_REGION": region,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_S3_ADDRESSING_STYLE": "path",
        "FIRECUBE_ENDPOINT_URL": endpoint,
        "FIRECUBE_ACCESS_KEY": access_key,
        "FIRECUBE_SECRET_KEY": secret_key,
        "FIRECUBE_REGION": region,
        "FIRECUBE_PATH_STYLE": "true",
    }


def run_staged_ingest(
    plugin: str,
    source: Path,
    target_uri: str,
    *,
    product_name: str,
    storage_type: str,
    env: dict[str, str] | None = None,
    resume: bool = False,
    batch_size: int = 5,
    extra_options: dict[str, str] | None = None,
    timeout: int = 300,
) -> dict[str, Any]:
    """Run a staged-mode ingest and return the last-emitted manifest."""
    args: list[str] = [
        "ingest",
        plugin,
        "--input-data",
        source.as_uri(),
        "--target",
        target_uri,
        "--product-name",
        product_name,
        "--storage-type",
        storage_type,
        "--storage-driver",
        "fsspec",
        "--write-mode",
        "staged",
        "--option",
        "no_progress=true",
        "--option",
        f"pipeline_batch_size={batch_size}",
    ]
    if resume:
        args.extend(["--option", "resume_existing=true"])
    for key, value in (extra_options or {}).items():
        args.extend(["--option", f"{key}={value}"])
    result = subprocess.run(
        firecube_command(*args),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env=env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return last_manifest(result.stdout)


def slot_digests(array: Any) -> list[str]:
    """Return the sha256 of every slot (index along axis 0) of ``array``, in slot order."""
    data = np.asarray(array[:])
    return [hashlib.sha256(data[slot].tobytes()).hexdigest() for slot in range(data.shape[0])]


class MergeProbe(DirectZarrIngestor):
    """One ``data/values`` array of 200 slots by 10 cells, fill 0.0, one slot write per item.

    A stored unit holds slots 0 to 99: a chunk, or a shard of ``shards`` slots over chunks of 10.
    """

    PRODUCT_NAME: ClassVar[str] = "merge_probe"
    time_dim_name: ClassVar[str] = "time"
    values: ClassVar[Mapping[int, float]] = {}
    shards: ClassVar[int | None] = None
    stride: ClassVar[int] = 1  # above 1, each item is a strided write over the cells
    fill: ClassVar[float] = 0.0

    @property
    def cells(self) -> tuple[int, ...]:
        return (10, 1) if self.stride > 1 else (10,)  # a strided write needs rows and columns

    def discover_source_files(self, ctx: Any) -> list[int]:
        return sorted(self.values)

    def index_spec(self, ctx: Any) -> IndexSpec:
        return IndexSpec(name="merge_probe_v1", groups={"data": IntegerAxis(slot_count=200)})

    def inspect_item(self, item: Any, ctx: Any) -> ItemInfo:
        return ItemInfo(coordinate=item)

    def zarr_schema(self, ctx: Any) -> list[ZarrGroupSpec]:
        spec = ZarrArraySpec(
            name="values",
            shape=(200, *self.cells),
            dtype="float32",
            chunks=(100 if self.shards is None else 10, *self.cells),
            shards=None if self.shards is None else (self.shards, *self.cells),
            fill_value=self.fill,
        )
        return [ZarrGroupSpec(group="data", arrays=[spec])]

    def build_write_intents(self, batch: Any, ctx: Any) -> list[Any]:
        strided = partial(IndexedWrite.region, y_slice=slice(0, 10, self.stride))
        return [
            (IndexedWrite.slot if self.stride == 1 else strided)(
                group="data",
                array="values",
                coordinate=int(slot),
                data=np.full((10 // self.stride, *self.cells[1:]), self.values[slot], np.float32),
            )
            for slot in batch.items
        ]


MergeProbe.name = "merge_probe"


def probe_ingest(
    monkeypatch: pytest.MonkeyPatch,
    target_uri: str,
    values: Mapping[int, float],
    *,
    write_mode: str,
    shards: int | None = None,
    resume: bool = False,
    force: bool = False,
    driver: str = "fsspec",
    env: dict[str, str] | None = None,
    options: Sequence[str] = (),
) -> Result:
    """Ingest ``{slot: value}`` of ``MergeProbe`` through the CLI and return the click result."""
    monkeypatch.setattr(loader, "_LOADED", True)
    monkeypatch.setattr(loader, "AVAILABLE_INGESTORS", {"merge_probe": MergeProbe})
    monkeypatch.setattr(MergeProbe, "values", values)
    monkeypatch.setattr(MergeProbe, "shards", shards)
    args = f"ingest merge_probe --target {target_uri} --product-name merge_probe.zarr".split()
    args += f"--storage-driver {driver} --write-mode {write_mode} --option no_progress=true".split()
    args += ["--option", "resume_existing=true"] * resume
    args += ["--option", "force_reingest=true"] * force
    args += [part for option in options for part in ("--option", option)]
    return CliRunner().invoke(cli, args, env=env)


def check_staged_resume_keeps_stored_slots(
    monkeypatch: pytest.MonkeyPatch,
    target_uri: str,
    open_values: Callable[[], Any],
    records_driver: Any = None,
    **cli_options: Any,
) -> None:
    """Stage slots 0 to 23, resume over 0 to 47: slots 0 to 23 keep their sha256, 24 to 47 are new.

    Each run records only the slots it wrote.
    """
    first = {slot: 10.0 + slot for slot in range(24)}
    result = probe_ingest(monkeypatch, target_uri, first, write_mode="staged", **cli_options)
    assert result.exit_code == 0, f"first run failed: {result.output[-700:]}{result.exception!r}"
    before = slot_digests(open_values())

    second = {slot: 100.0 + slot for slot in range(48)}
    result = probe_ingest(
        monkeypatch, target_uri, second, write_mode="staged", resume=True, **cli_options
    )
    assert result.exit_code == 0, f"resumed run failed: {result.output[-700:]}{result.exception!r}"

    after = open_values()
    assert slot_digests(after)[:24] == before[:24], "a stored slot of the first run changed"
    assert np.asarray(after[24:48, :]).tolist() == [[100.0 + s] * 10 for s in range(24, 48)]
    assert run_records(target_uri, records_driver) == [
        ("complete", list(range(24))),
        ("complete", list(range(24, 48))),
    ], "a run recorded slots other than the ones it wrote"


def run_records(target_uri: str, driver: Any = None) -> list[tuple[str, list[int]]]:
    """Each run of the product, oldest first: its status and the slots its active spans record."""
    with open_product(target_uri, format="zarr", driver=driver, require_label=False) as product:
        records = product.records
        runs = [(run.status, records.spans_of_run(run.run_id)) for run in records.list_runs()]
    out = []
    for status, spans in runs:
        ranges = [rng for span in spans for rng in (span.record or {})["span"]["time_index_ranges"]]
        out.append((status, sorted(s for lo, hi in ranges for s in range(lo, hi + 1))))
    return out


def after_merge_read(
    monkeypatch: pytest.MonkeyPatch, filesystem: type, key: str, hook: Callable[[], None]
) -> list[str]:
    """Run ``hook`` once, right after ``read_snapshot`` of an object whose URI holds ``key``."""
    fired: list[str] = []
    read = filesystem.read_snapshot  # pyright: ignore[reportAttributeAccessIssue]

    def read_snapshot(self: Any, uri: Any) -> Any:
        snapshot = read(self, uri)
        if key in uri.to_str() and not fired:
            fired.append(uri.to_str())
            hook()
        return snapshot

    monkeypatch.setattr(filesystem, "read_snapshot", read_snapshot)
    return fired


def record_compare_replace(
    monkeypatch: pytest.MonkeyPatch, filesystem: type, key: str
) -> list[type | None]:
    """Record, per real ``compare_replace`` of an object whose URI holds ``key``, its exception type."""
    outcomes: list[type | None] = []
    replace = filesystem.compare_replace  # pyright: ignore[reportAttributeAccessIssue]

    def compare_replace(self: Any, uri: Any, validator: str, data: bytes) -> Any:
        outcome = None
        try:
            return replace(self, uri, validator, data)
        except Exception as exc:
            outcome = type(exc)
            raise
        finally:
            if key in uri.to_str():
                outcomes.append(outcome)

    monkeypatch.setattr(filesystem, "compare_replace", compare_replace)
    return outcomes
