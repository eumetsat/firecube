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

"""One lifecycle matrix over every maintenance command: kill, dry-run, abandon and Ctrl-C.

New module: the rows are shared by four tests and no other module owns a command-by-command
matrix. A command joins the matrix by one `ROWS` entry whose builder returns its `World`.
The kills run in a child process through `tests.helpers.kill`.
"""

from __future__ import annotations

import errno
import json
import zipfile
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.types import EVENT_RECORD_UPSERT, SCHEMA_VERSION, WriteDomain
from firecube.core.product.open import open_product
from firecube.maintenance._run import MaintenanceRun
from tests.helpers.kill import KILLED, REPOSITORY, WINDOWS, run_command
from tests.helpers.runs import write_intact_run
from tests.helpers.storage import make_test_binding
from tests.integration.test_delete_span_region_nan_fill import PRODUCT as DELETE_LABEL
from tests.integration.test_delete_span_region_nan_fill import _seed_append_store

pytestmark = [pytest.mark.integration, pytest.mark.contract]

LABEL = "p.zarr"
CONFIRM = ["--yes-i-really-mean-it"]
RETITLE = "cli-test:retitle"
CRASH_LAYOUT = (
    "--chunks time=1,lat=3,lon=3 --shards time=4,lat=6,lon=6 --workers 1 --memory-budget 64KiB"
)
PUBLISH = "firecube.core.zarr.guard.metadata_authority:publish_raw"
DELETE = "firecube.core.zarr.guard.metadata_authority:delete_raw"
PREALLOCATE_PLUGIN = "direct_zarr_capable_test_plugin"
PREALLOCATE_LABEL = "direct_zarr_capable_test_product"


def _fc(*args: str, code: int = 0):
    result = CliRunner().invoke(cli, list(args))
    assert result.exit_code == code, result.output
    return result


@dataclass
class World:
    """One command on a fresh store: its arguments, its stores and the proof that it finished."""

    args: list[str]
    control: Path  # the store whose control plane records the command's run
    check: Callable[[], None]  # asserts the work of a finished command
    claimed: tuple[Path, ...] = ()  # every store the command claims; defaults to `control`
    refuse_on: Path | None = None  # where an admission refusal is staged; defaults to `control`
    confirm: list[str] = field(default_factory=lambda: list(CONFIRM))
    label: str = LABEL
    lists_metadata: bool = False  # `zarr metadata list` shows the command's runs

    def __post_init__(self) -> None:
        self.claimed = self.claimed or (self.control,)

    @property
    def real(self) -> list[str]:
        return [*self.args, *self.confirm]

    @property
    def dry(self) -> list[str]:
        return [*self.args, *self.confirm, "--dry-run"]  # the same confirmation as the real run


def _adopted_store(base: Path, *, adopt: bool = True) -> Path:
    store = base / "p.zarr"
    data = {"temp": (("time", "x"), np.arange(12.0).reshape(4, 3), {"units": "K"})}
    xr.Dataset(data, attrs={"source": "orig"}).to_zarr(store, zarr_format=3, consolidated=True)
    if adopt:
        _fc("adopt", "--target", store.as_uri(), "--product-name", LABEL, *CONFIRM)
    return store


def _group_attrs(store: Path, node: str = "") -> dict:
    group = zarr.open_group(store, mode="r", use_consolidated=False)
    return dict(group[node].attrs if node else group.attrs)


def _metadata_rows(store: Path) -> list[dict]:
    return json.loads(
        _fc("zarr", "metadata", "list", "--target", store.as_uri(), "-f", "json").output
    )


def _release_world(base: Path) -> World:
    store, artifact = _adopted_store(base), base / "a.zip"
    args = ["release", "create", "1.0", "--output", artifact.as_uri(), "--target", store.as_uri()]

    def check() -> None:
        listed = _fc("release", "list", "--target", store.as_uri(), "-f", "json").stdout
        assert "1.0" in listed and artifact.is_file()

    return World(args, store, check)


def _restore_world(base: Path) -> World:
    store = _adopted_store(base)
    _fc("zarr", "metadata", "apply", RETITLE, "--target", store.as_uri(), *CONFIRM)
    snapshots = json.loads(_fc("snapshot", "list", "--target", store.as_uri(), "-f", "json").output)
    args = ["snapshot", "restore", snapshots[0]["snapshot_id"], "--target", store.as_uri()]

    def check() -> None:
        assert "title" not in _group_attrs(store)
        undone = [r.get("state") for r in _metadata_rows(store) if r["step_id"] == RETITLE]
        assert undone == ["undone"]  # a completed restore undid the revision

    return World(args, store, check, lists_metadata=True)


def _apply_world(base: Path) -> World:
    store = _adopted_store(base)
    args = ["zarr", "metadata", "apply", RETITLE, "--target", store.as_uri()]

    def check() -> None:
        assert _group_attrs(store)["title"] == "Retitled"

    return World(args, store, check, lists_metadata=True)


def _set_world(base: Path) -> World:
    store = _adopted_store(base)
    args = [
        "zarr",
        "metadata",
        "set",
        "--node",
        "temp",
        "long_name=Fixed",
        "--target",
        store.as_uri(),
    ]

    def check() -> None:
        assert _group_attrs(store, "temp")["long_name"] == "Fixed"

    return World(args, store, check, lists_metadata=True)


def _consolidate_world(base: Path) -> World:
    store = _adopted_store(base)
    zarr.open_array(store, path="temp", mode="r+", zarr_format=3).resize((6, 3))  # under its image
    args = ["zarr", "metadata", "consolidate", "--target", store.as_uri()]

    def check() -> None:
        # a default open trusts the consolidated image
        member = zarr.open_group(store, mode="r")["temp"]
        assert isinstance(member, zarr.Array) and member.shape == (6, 3)

    return World(args, store, check, confirm=[])


def _adopt_world(base: Path) -> World:
    store = _adopted_store(base, adopt=False)
    args = ["adopt", "--target", store.as_uri(), "--product-name", LABEL]

    def check() -> None:
        assert (store / ".firecube" / "product.json").is_file()

    return World(args, store, check)


def _upgrade_world(base: Path) -> World:
    store = base / "p.zarr"
    root = zarr.open_group(store, mode="w", zarr_format=2, attributes={"title": "m"})
    for parent in (root, root.create_group("grp")):
        array = parent.create_array(
            "a", shape=(3, 9), chunks=(2, 3), dtype="i4", fill_value=0,
            attributes={"_ARRAY_DIMENSIONS": ["y", "x"]},
        )  # fmt: skip
        array[...] = 1
    zarr.consolidate_metadata(store)
    _fc("adopt", "--target", store.as_uri(), "--product-name", LABEL, *CONFIRM)

    def check() -> None:
        assert (store / "zarr.json").is_file() and not (store / ".zgroup").exists()

    return World(["zarr", "upgrade", "--target", store.as_uri()], store, check)


def _rechunk_world(base: Path) -> World:
    src, dst = base / "src.zarr", base / "t.zarr"
    values = np.random.default_rng(0).standard_normal((8, 12, 12)).astype("f4")
    root = zarr.open_group(src, mode="w", zarr_format=3)
    root.create_array(
        "temp", shape=values.shape, dtype="f4", chunks=(2, 3, 3), fill_value=np.nan,
        dimension_names=["time", "lat", "lon"],
    )[...] = values  # fmt: skip
    zarr.consolidate_metadata(root.store)
    _fc("adopt", "--target", src.as_uri(), "--product-name", LABEL, *CONFIRM)
    _fc("snapshot", "take", "--target", src.as_uri(), "--inventory")  # the pin a rechunk reads
    args = ["zarr", "rechunk", "--target", src.as_uri(), "--output", dst.as_uri()]
    args += [*CRASH_LAYOUT.split(), "--storage-driver", "fsspec"]

    def check() -> None:
        copy = zarr.open_array(dst / "temp", mode="r")
        assert copy.chunks == (1, 3, 3)
        np.testing.assert_array_equal(np.asarray(copy[...]), values)

    return World(args, dst, check, claimed=(src, dst), refuse_on=src, confirm=[])


def _archive_create_world(base: Path) -> World:
    store, archive = _adopted_store(base), base / "out.zip"
    args = ["archive", "create", "--target", store.as_uri(), "--archive", archive.as_uri()]
    args += ["--archive-format", "zip", "--overwrite", "--storage-type", "local"]
    args += ["--storage-driver", "fsspec"]

    def check() -> None:
        with zipfile.ZipFile(archive) as opened:
            assert opened.testzip() is None and opened.namelist()

    return World(args, store, check)


def _archive_restore_world(base: Path) -> World:
    source, archive, target = base / "source.zarr", base / "a.zip", base / "restored.zarr"
    zarr.open_group(source, mode="w").create_array("a", data=np.arange(6.0))
    with zipfile.ZipFile(archive, "w") as packed:
        for path in filter(Path.is_file, source.rglob("*")):
            packed.write(path, path.relative_to(source).as_posix())
    args = ["archive", "restore", "--archive", archive.as_uri(), "--target", target.as_uri()]
    args += ["--overwrite", "--product-name", "restored.zarr", "--storage-type", "local"]
    args += ["--storage-driver", "fsspec"]

    def check() -> None:
        restored = zarr.open_array(target, path="a", mode="r")
        np.testing.assert_array_equal(np.asarray(restored[...]), np.arange(6.0))

    return World(args, target, check, label="restored.zarr")


def _preallocate_world(base: Path) -> World:
    target = base / "out.zarr"
    args = ["zarr", "preallocate", PREALLOCATE_PLUGIN, "--target", target.as_uri()]
    args += ["--product-name", PREALLOCATE_LABEL, "--storage-type", "local"]
    args += ["--storage-driver", "fsspec", "--write-mode", "direct"]

    def check() -> None:
        assert (target / "zarr.json").is_file()

    return World(args, target, check, confirm=[], label=PREALLOCATE_LABEL)


@dataclass(frozen=True)
class Row:
    """How the kill harness watches one command."""

    build: Callable[[Path], World]
    writes: tuple[str, ...] = ()  # the calls that write the store
    mid_write: int = 2  # the write before which `mid_write` is reached
    journals: bool = False  # the command writes a journal before its first store write
    arm_on: str = "start"  # `claim` for a command that records its start after its work
    records_after_work: bool = False  # start and end records are one step after the work
    abandon_window: str = "mid_write"  # where a second manager acts and Ctrl-C lands

    @property
    def windows(self) -> list[str]:
        skipped = {"after_start"} if self.records_after_work else set()
        skipped |= set() if self.journals else {"after_journal"}
        skipped |= set() if self.writes else {"mid_write"}
        return [w for w in WINDOWS if w not in skipped]

    def kill_args(self, world: World) -> dict:
        return {
            "writes": self.writes, "mid_write": self.mid_write, "arm_on": self.arm_on,
            "last_write_before_start": self.records_after_work,
            "control_uri": world.control.as_uri(), "label": world.label,
        }  # fmt: skip


ROWS = {
    "release_create": Row(_release_world, ("firecube.core.controlplane:ChunkManager.publish_current_release",), mid_write=1),
    "snapshot_restore": Row(_restore_world, (PUBLISH,), journals=True),
    "metadata_apply": Row(_apply_world, (PUBLISH,), journals=True),
    "metadata_set": Row(_set_world, (PUBLISH,), journals=True),
    "metadata_consolidate": Row(_consolidate_world, (PUBLISH,), mid_write=1),
    "adopt": Row(_adopt_world, abandon_window="after_start"),
    "upgrade": Row(_upgrade_world, (PUBLISH, DELETE), journals=True),
    "rechunk": Row(_rechunk_world, ("firecube.core.zarr.guard.guarded_write:guarded_write",), journals=True),
    "archive_create": Row(_archive_create_world, ("firecube.core.archive.zip.archive:zarr_to_zip",), mid_write=1, arm_on="claim", records_after_work=True),
    "archive_restore": Row(_archive_restore_world, ("firecube.core.storage.session:StorageSession.put_bytes",)),
}  # fmt: skip
PREALLOCATE = Row(_preallocate_world, abandon_window="after_start")
KILL_CASES = [(name, window) for name, row in ROWS.items() for window in row.windows]
KILL_IDS = [f"{name}-{window}" for name, window in KILL_CASES]


def _listing(store: Path, *words: str) -> list[dict]:
    if not (store / ".firecube").is_dir():
        return []
    return json.loads(
        _fc("chunks", *words, "list", "--target", store.as_uri(), "-f", "json").stdout
    )


def _runs(store: Path) -> dict[str, str]:
    """Run id to status, as `chunks runs list` shows it."""
    return {r["run_id"]: r["status"] for r in _listing(store, "runs")}


def _claim_domains(store: Path) -> list[str]:
    return [c.get("domain") or c["domain_id"] for c in _listing(store, "claims")]


def _new_statuses(world: World, before: dict[str, str]) -> list[str]:
    return sorted(s for run, s in _runs(world.control).items() if run not in before)


def _claims_left(world: World) -> dict[str, list[str]]:
    return {str(store): domains for store in world.claimed if (domains := _claim_domains(store))}


def _markers(store: Path) -> list[Path]:
    return list((store / ".firecube" / "attempts").glob("*.json"))


def _recover(world: World) -> None:
    """The documented recovery: abandon each unfinished run, clear each claim that is left.

    An abandon leaves its attempt marker as a tombstone, and the admission refuses on every
    marker. The stale sweep removes it once its `hb` is stale, 120 s after the killed
    command's last beat; the marker is aged here instead of waited for.
    """
    for store in world.claimed:
        for run_id, status in _runs(store).items():
            if status == "started":
                abandon = ["chunks", "runs", "abandon", "--target", store.as_uri()]
                _fc(*abandon, "--run-id", run_id, "--reason", "killed", *CONFIRM)
        for domain in _claim_domains(store):
            clear = ["chunks", "claims", "clear", "--target", store.as_uri(), "--domain", domain]
            _fc(*clear, "--force", *CONFIRM)
        if markers := _markers(store):
            _fc(*world.real, code=1)  # the tombstone refuses a rerun until the sweep removes it
            for marker in markers:
                marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": 1.0}))
            sweep = ["chunks", "runs", "abandon", "--target", store.as_uri(), "--all-stale"]
            _fc(*sweep, "--reason", "killed", *CONFIRM)


def _journals(store: Path) -> set[str]:
    """The ids of the runs that hold a durable journal (`plan.json`)."""
    return {p.parent.name for p in (store / ".firecube" / "runs").glob("*/plan.json")}


def _payload(store: Path) -> dict[str, bytes]:
    """Every file of the store outside its control plane."""
    return {
        p.relative_to(store).as_posix(): p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and ".firecube" not in p.relative_to(store).parts
    }


def _held_state(*stores: Path) -> dict[str, bytes]:
    """Every file under the stores except the claim records, whose heartbeat rewrites them."""
    return {
        str(p): p.read_bytes()
        for store in stores
        for p in sorted(store.rglob("*"))
        if p.is_file() and "claims" not in p.relative_to(store).parts
    }


def _expected_statuses(row: Row, window: str) -> list[str]:
    if window == "after_completion":
        return ["complete"]
    if window == "after_claim" or row.records_after_work:
        return []  # the run is not recorded yet
    return ["started"]


@pytest.mark.parametrize(("name", "window"), KILL_CASES, ids=KILL_IDS)
def test_killed_command_shows_its_true_state_refuses_a_rerun_and_converges_after_abandon(
    tmp_path, name, window
):
    row = ROWS[name]
    world = row.build(tmp_path)
    before, journals_before = _runs(world.control), _journals(world.control)
    payload_before = _payload(world.control)

    child = run_command(world.real, window=window, **row.kill_args(world))

    assert child.returncode == KILLED, f"window never reached: {child.stderr[-1500:]}"
    assert _new_statuses(world, before) == _expected_statuses(row, window)
    if row.journals:
        # The order is claim, start record, journal, payload writes.
        journaled = _journals(world.control) - journals_before
        run_ids = {r for r in _runs(world.control) if r not in before}
        expected = set() if window in {"after_claim", "after_start"} else set(run_ids)
        if name == "rechunk" and window in {"after_last_write", "after_completion"}:
            # Rechunk also keeps a completeness record in a slot of its own, `rechunked-<id>`,
            # written before the completion record.
            expected |= {f"rechunked-{r.removeprefix('rechunk-')}" for r in run_ids}
        assert journaled == expected, (journaled, expected)
        if window == "after_journal":
            assert _payload(world.control) == payload_before, "a payload write preceded the journal"
    if world.lists_metadata:
        _metadata_rows(world.control)  # the listing reads the unfinished run without failing
    # A run or a claim is left, so the rerun refuses instead of reporting that nothing is to do.
    _fc(*world.real, code=1)

    _recover(world)
    _fc(*world.real)

    world.check()
    assert "started" not in _runs(world.control).values()
    assert _claims_left(world) == {}
    if world.lists_metadata:
        assert "started" not in {r["status"] for r in _metadata_rows(world.control)}


def _seed_chunk_records(base: Path) -> tuple[Path, Callable[[], None]]:
    """A store with two chunk records, each with its stored object; no `ROWS` world holds one."""
    store, keys = base / DELETE_LABEL, ["G/FWI/c/0/0/0", "G/FWI/c/0/0/1"]
    for key in keys:
        (store / key).parent.mkdir(parents=True, exist_ok=True)
        (store / key).write_bytes(b"payload")
    manager = ChunkManager(binding=make_test_binding(base, product=DELETE_LABEL), workspace=base)
    run = {
        "product": DELETE_LABEL, "run_id": "run-001", "output_path": store.as_uri(),
        "output_format": "zarr", "meta": {"plugin": "test"},
    }  # fmt: skip
    try:
        manager.record_run_started(**run, size=0)
        for key in keys:  # chunk-type records have no producer in the facade
            manager.repo._writer(DELETE_LABEL, "run-001", resume_existing=True).append(
                EVENT_RECORD_UPSERT,
                {"type": "chunk", "key": key, "size": 7, "timestamp": 1.0,
                 "schema_version": SCHEMA_VERSION},
                meta={}, flush=True,
            )  # fmt: skip
        manager.record_run_terminal(**run, size=14, status="complete")
    finally:
        manager.close()

    def objects_gone() -> None:
        assert [key for key in keys if (store / key).exists()] == []

    return store, objects_gone


def _seed_spans(base: Path) -> tuple[Path, Callable[[], None]]:
    """An append store with two spans that `chunks delete-span` fills by region."""
    _seed_append_store(base)

    def regions_read_as_fill() -> None:
        values = np.asarray(
            zarr.open_array(base / DELETE_LABEL, path="default/precipitation", mode="r")[:]
        )
        assert np.isnan(values).all(), "a span region still holds data"

    return base / DELETE_LABEL, regions_read_as_fill


DELETIONS = {
    # name: seed, the call that removes one object or fills one region, nothing-left message
    "chunks delete": (
        _seed_chunk_records, "fsspec.implementations.local:LocalFileSystem.rm_file",
        "No chunks found matching the given criteria.", ["delete", "--yes-i-really-mean-it"],
    ),
    "chunks delete-span": (
        _seed_spans, "firecube.core.controlplane.deletion:delete_span_via_region_nan_fill",
        "No span records found matching criteria.", ["delete-span", "--force", "--yes-i-really-mean-it"],
    ),
}  # fmt: skip


@pytest.mark.parametrize("name", list(DELETIONS))
def test_a_killed_deletion_is_released_by_abandon_and_completed_by_a_rerun(
    tmp_path, monkeypatch, name
):
    monkeypatch.setenv("FIRECUBE_STORAGE_TYPE", "local")
    monkeypatch.setenv("FIRECUBE_STORAGE_DRIVER", "fsspec")
    seed, removal, nothing_left, words = DELETIONS[name]
    store, finished = seed(tmp_path)
    target = ["--target", store.as_uri()]
    deletion = ["chunks", "--workspace", str(tmp_path), words[0], *target, *words[1:]]
    before = _runs(store)

    # The second object removal, or the second region fill, is never made.
    child = run_command(
        deletion, window="mid_write", writes=[removal], mid_write=2, plane=REPOSITORY,
        control_uri=store.as_uri(), label=DELETE_LABEL,
    )  # fmt: skip

    assert child.returncode == KILLED, f"window never reached: {child.stderr[-1500:]}"
    (run_id,) = [run for run, status in _runs(store).items() if run not in before]
    assert _runs(store)[run_id] == "started"
    assert _claim_domains(store), "the killed deletion holds no claim"
    _fc(*deletion, code=1)  # a rerun is refused while the killed run is unfinished

    _fc("chunks", "runs", "abandon", *target, "--run-id", run_id, "--reason", "killed", *CONFIRM)

    assert _runs(store)[run_id] == "abandoned"
    assert _claim_domains(store) == [], "the abandon left the deletion's claim held"
    for marker in _markers(store):  # the abandon leaves a tombstone until its heartbeat is stale
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": 1.0}))
        sweep = ["chunks", "runs", "abandon", *target, "--all-stale", "--reason", "killed"]
        _fc(*sweep, *CONFIRM)
    _fc(*deletion)

    finished()
    preview = _fc("chunks", "--workspace", str(tmp_path), words[0], *target, "--dry-run")
    assert nothing_left in preview.output  # no record of the deletion is left
    assert "started" not in _runs(store).values()
    assert _claim_domains(store) == []


def _stage_refusal(store: Path, label: str, state: str, stack) -> None:
    """Make `store` refuse admission: a held writer claim, a started run or a damaged run."""
    if state == "damaged_run":
        # Only a writer's run holds an attempt marker, and the marker is what the admission
        # lists. A hand-made run directory without one is invisible to it, so the
        # damage is done to the record of a started run that holds its marker.
        run_dir = write_intact_run(store, label=label, run_id="damaged-run", status="started")
        (run_dir / "run.json").write_text("{not json")
        return
    product = stack.enter_context(
        open_product(store.as_uri(), format="zarr", product_name=label, require_label=False)
    )
    if state == "claim":
        # `zarr_append` is read per stored group; the root is the one every store has.
        domain = WriteDomain(product=label, category="zarr_append", name="/")
        stack.callback(
            product.manager.acquire_claim(product=label, domain=domain, owner_id="w").release
        )
    else:
        product.manager.record_run_started(
            product=label, run_id="stuck-run", output_path="", output_format="zarr", size=0, meta={}
        )


@pytest.mark.parametrize("state", ["claim", "started_run", "damaged_run"])
@pytest.mark.parametrize("name", list(ROWS))
def test_dry_run_exits_with_the_code_of_the_real_run_on_an_admission_refusal(tmp_path, name, state):
    world = ROWS[name].build(tmp_path)
    blocker = {
        "claim": "zarr_append:/",
        "started_run": "stuck-run",
        "damaged_run": "damaged-run",
    }
    stores = {world.control, world.refuse_on or world.control, *world.claimed}
    with ExitStack() as stack:
        _stage_refusal(world.refuse_on or world.control, world.label, state, stack)
        held = _held_state(*stores)
        claims = [_claim_domains(store) for store in stores]
        dry = CliRunner().invoke(cli, world.dry)
        assert _held_state(*stores) == held, "the dry run wrote a file"
        assert [_claim_domains(store) for store in stores] == claims, "the dry run took a claim"
        real = CliRunner().invoke(cli, world.real)

    assert (real.exit_code, dry.exit_code) == (1, 1), f"real: {real.output}\ndry: {dry.output}"
    assert blocker[state] in real.output and blocker[state] in dry.output


def test_rechunk_never_marks_its_source_store_though_it_shares_the_target_label(tmp_path):
    world = ROWS["rechunk"].build(tmp_path)
    source = world.claimed[0]
    control_files = lambda: {p for p in (source / ".firecube").rglob("*") if p.is_file()}  # noqa: E731
    before = control_files()
    result = CliRunner().invoke(cli, world.real)
    assert result.exit_code == 0, result.output
    assert control_files() == before, "rechunk wrote a marker, run or entry into its source"
    assert _runs(world.control), "the target records its own run"


@pytest.mark.parametrize("name", [*ROWS, "preallocate"])
def test_abandon_from_a_second_manager_fails_the_command_and_leaves_the_run_abandoned(
    tmp_path, name
):
    row = PREALLOCATE if name == "preallocate" else ROWS[name]
    world = row.build(tmp_path)
    before, observed = _runs(world.control), tmp_path / "observed.json"

    child = run_command(
        world.real, window=row.abandon_window, action="abandon", observed=observed,
        **row.kill_args(world),
    )  # fmt: skip

    assert observed.is_file(), f"window never reached: {child.stderr[-1500:]}"
    assert child.returncode == 1, child.stderr[-1500:]
    seen, statuses = json.loads(observed.read_text()), _runs(world.control)
    if row.records_after_work:
        # The create records no run until its work ends: the second manager sees only its claim,
        # clears it, and the create records itself failed at its guarded completion.
        assert seen["runs"] == [] and seen["claims"]
        assert _new_statuses(world, before) == ["failed"]
    else:
        assert seen["runs"] and {statuses[run] for run in seen["runs"]} == {"abandoned"}
    assert "started" not in statuses.values()
    assert _claims_left(world) == {}


@pytest.mark.parametrize("name", list(ROWS))
def test_ctrl_c_records_the_run_failed_releases_the_claim_and_exits_130(tmp_path, name):
    row = ROWS[name]
    world = row.build(tmp_path)
    before = _runs(world.control)

    child = run_command(
        world.real, window=row.abandon_window, action="sigint", **row.kill_args(world)
    )

    assert child.returncode == 130, child.stderr[-1500:]
    if name == "archive_restore":
        # A restore ends without a ledger number, so no listing shows it; its run.json says failed.
        records = (world.control / ".firecube" / "runs").glob("archive-restore-*/run.json")
        assert _new_statuses(world, before) == []
        assert [json.loads(p.read_text())["status"] for p in records] == ["failed"]
    else:
        assert _new_statuses(world, before) == ["failed"]
    assert _claims_left(world) == {}


@pytest.mark.parametrize("name", list(ROWS))
def test_ctrl_c_at_the_entry_of_the_claim_release_still_leaves_no_claim_held(
    tmp_path, monkeypatch, name
):
    world = ROWS[name].build(tmp_path)
    real_release, interrupted, held = MaintenanceRun._release, [], []

    def interrupt_once(self, pending):
        if not interrupted:
            interrupted.append(True)
            held.extend(self._handles)
            raise KeyboardInterrupt
        return real_release(self, pending)

    monkeypatch.setattr(MaintenanceRun, "_release", interrupt_once)
    try:
        result = CliRunner().invoke(cli, world.real)
        assert interrupted, f"the command never released a claim: {result.output}"
        assert result.exit_code == 130, f"the interrupt was swallowed: {result.output}"
        assert _claims_left(world) == {}, "the interrupted release left a claim held"
    finally:
        for handle in held:  # a claim the interrupt left behind keeps its heartbeat alive
            handle.release()


@pytest.mark.parametrize("record", ["record_maintenance_started", "record_maintenance_completed"])
@pytest.mark.parametrize("name", list(ROWS))
def test_a_full_disk_in_a_run_record_exits_4_and_frees_the_claims(
    tmp_path, monkeypatch, name, record
):
    world = ROWS[name].build(tmp_path)

    def disk_full(self, **kwargs):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(ChunkManager, record, disk_full)
    result = CliRunner().invoke(cli, world.real)

    if (name, record) == ("archive_restore", "record_maintenance_completed"):
        # The terminal entry of the run committed before the audit record
        # failed, so the failed audit record is a warning and the run stays complete.
        assert result.exit_code == 0, f"exit {result.exit_code}: {result.output}"
        assert "Warning: run " in result.output, result.output
        assert "is complete, but its maintenance record is not written" in result.output
        (run_id,) = _runs(world.control)
        run_dir = world.control / ".firecube" / "runs" / run_id
        assert json.loads((run_dir / "run.json").read_text())["status"] == "complete"
        ledger = [
            json.loads(p.read_text())
            for p in sorted((world.control / ".firecube").glob("ledger/*/*.json"))
        ]
        assert [(e["run_id"], e["kind"]) for e in ledger] == [(run_id, "complete")]
        assert _runs(world.control) == {run_id: "complete"}
    else:
        assert result.exit_code == 4, f"exit {result.exit_code}: {result.output}"
    assert _claims_left(world) == {}
