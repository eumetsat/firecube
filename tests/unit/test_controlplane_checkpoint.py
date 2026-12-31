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

"""The checkpoint under `.firecube/checkpoint/` has no test file that covers it from inside, so it has this one.

Every row builds a history through the public calls of `ChunkManager` and `SpanRecorder`, then
reads the stored keys of the checkpoint and the answers of the question methods. The oracle is
a dict of the active cells that each row keeps beside the history, never the code under test.
Nothing here imports the checkpoint module, so the file collects before it exists.

A checkpoint counts as valid only through `_verified_checkpoint`, which follows the chain
hint, manifest, blocks and checks the content against the oracle, so that an empty manifest or an
empty block is not taken for a checkpoint. The healthy consumption of a checkpoint by a reader is
proven only by the checkpoint reader cost row, because the question methods arrive with that node.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import random
import re
import shutil
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing, suppress
from operator import attrgetter
from pathlib import Path
from typing import Any, cast

import pytest

from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane._event_processor import apply_events
from firecube.core.controlplane._ledger import winners
from firecube.core.controlplane._projection import _apply_overwrite_ranges_to_active_coverage
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.ingestor.runtime.recording import SpanRecorder
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from firecube.ingestor.types.context import IngestResult, OutputPaths, ResultMetrics
from firecube.ingestor.types.result_metrics import PipelineMetrics, StorageMetrics
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import count_driver_requests

pytestmark = pytest.mark.unit

PRODUCT = "product.zarr"
GROUPS = ("g0", "g1")
CELLS = (0, 1, 2, 3, 40, 41, 80)  # a cell is 8 slots: slots 0 to 31, 320 to 335, 640 to 647
WINDOWS = ((0, 8), (20, 60), (0, 700))
TIME_WINDOW = ("2024-01-01T00:00:00Z", "2024-01-03T23:59:59Z")  # the days of cells 0, 1 and 2
DRIVERS = {
    "fsspec": (FsspecFilesystem, FsspecAtomicWriter),
    "obstore": (ObstoreFilesystem, ObstoreAtomicWriter),
}
Active = dict[tuple[str, int], str]  # (group, cell) -> the run whose span is active there
Hook = Callable[[str, str, Callable[[], Any]], Any]  # (method, path, perform the call) -> result


def _pin_heartbeats(patch: pytest.MonkeyPatch) -> None:
    """No wall-clock renewal inside a row: a renewal is a driver call that depends on load."""
    writer = cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__)
    claims = cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__)
    patch.setitem(writer, "heartbeat_threshold_s", 1e9)
    patch.setitem(claims, "heartbeat_interval_s", 10**9)


@pytest.fixture(autouse=True)
def _pinned_heartbeats(monkeypatch: pytest.MonkeyPatch) -> None:
    _pin_heartbeats(monkeypatch)


def _manager(tmp_path: Path, driver: str = "fsspec") -> ChunkManager:
    binding = make_test_binding(tmp_path, product=PRODUCT, driver=driver)  # type: ignore[arg-type]
    return ChunkManager(binding=binding, workspace=tmp_path)


def _coverage(group: str, cell: int, width: int = 1) -> SpanCoverage:
    last = cell + width - 1
    day, end = (f"2024-{1 + c // 28:02d}-{1 + c % 28:02d}" for c in (cell, last))
    return SpanCoverage(
        group=group,
        arrays=[f"{group}/v"],
        time_index_ranges=[[8 * cell, 8 * last + 7]],
        time_min=f"{day}T00:00:00Z",
        time_max=f"{end}T23:00:00Z",
    )


def _start(manager: ChunkManager, tmp_path: Path, run_id: str) -> None:
    manager.record_run_started(
        product=PRODUCT, run_id=run_id, output_path=str(tmp_path / PRODUCT),
        output_format="zarr", size=0, meta={"plugin": "p"},
    )  # fmt: skip


def _complete(manager: ChunkManager, tmp_path: Path, run_id: str, group: str, cell: int, *, force: bool, width: int = 1) -> None:  # fmt: skip
    """A run that writes `width` cells from `cell` and completes; `force` replaces what is active there."""
    _start(manager, tmp_path, run_id)
    cover = _coverage(group, cell, width)
    metrics = ResultMetrics(storage=StorageMetrics(bytes=1), pipeline=PipelineMetrics(coverage=[cover]))  # fmt: skip
    result = IngestResult(outputs=OutputPaths(primary=str(tmp_path / PRODUCT)), output_format="zarr", metrics=metrics)  # fmt: skip
    SpanRecorder(manager).register_run(
        result=result, run_id=run_id, product=PRODUCT,
        slice_meta={"plugin": "p", "group": group}, force_reingest=force,
    )  # fmt: skip


def _grow(tmp_path: Path, active: Active, count: int, start: int = 0, driver: str = "fsspec") -> None:  # fmt: skip
    """`count` plain runs, each on a cell of its own, in one manager per run."""
    for i in range(start, start + count):
        group, cell = GROUPS[i % 2], CELLS[(i // 2) % len(CELLS)]
        run_id = f"r{i:03d}"
        with closing(_manager(tmp_path, driver)) as manager:
            _complete(manager, tmp_path, run_id, group, cell, force=(group, cell) in active)
        active[group, cell] = run_id


def _signature(spans: Any) -> list[tuple[Any, ...]]:
    return sorted((s.meta["group"], s.meta["run_id"], s.slot_ranges) for s in spans)


def _expected(active: Active) -> dict[str, Any]:
    """What every question answers for the active cells, computed from the dict alone."""

    def spans(keep: Callable[[str, int], bool]) -> list[tuple[Any, ...]]:
        return sorted((g, r, ((8 * c, 8 * c + 8),)) for (g, c), r in active.items() if keep(g, c))

    runs = sorted(set(active.values()))
    return {
        "all": spans(lambda g, c: True),
        "windows": {
            (g, s, e): spans(lambda g2, c, g=g, s=s, e=e: g2 == g and 8 * c < e and 8 * c + 8 > s)
            for g in GROUPS
            for s, e in WINDOWS
        },
        "starts": {
            g: [8 * c for (g2, c) in sorted(active) if g2 == g]
            for g in GROUPS
            if any(g2 == g for g2, _ in active)
        },
        "of_run": {r: spans(lambda g, c, r=r: active[g, c] == r) for r in [*runs, "no-such-run"]},
        "in_time": spans(lambda g, c: c in (0, 1, 2)),
        "has_runs": True,
        "has_active": bool(active),
        "plugin_p": bool(active),
        "plugin_other": False,
    }


def _answers(tmp_path: Path, active: Active, driver: str = "fsspec") -> dict[str, Any]:
    """The same questions, asked of a fresh manager so that no cache hides a stored difference."""
    with closing(_manager(tmp_path, driver)) as m:
        windows = {(g, s, e): _signature(m.spans_overlapping(product=PRODUCT, group=g, start=s, end=e)) for g in GROUPS for s, e in WINDOWS}  # fmt: skip
        coverage = m.slot_coverage(product=PRODUCT)
        runs = [*sorted(set(active.values())), "no-such-run"]
        return {
            "all": _signature(m.list_spans(product=PRODUCT, chunk_type="span")),
            "windows": windows,
            "starts": {g: [s for a, b in rs for s in range(a, b, 8)] for g, rs in coverage.items()},
            "of_run": {r: _signature(m.spans_of_run(product=PRODUCT, run_id=r)) for r in runs},
            "in_time": _signature(
                m.list_spans(product=PRODUCT, chunk_type="span", time_overlaps=TIME_WINDOW)
            ),
            "has_runs": m.has_runs(product=PRODUCT),
            "has_active": m.has_active_spans(product=PRODUCT),
            "plugin_p": m.has_active_spans(product=PRODUCT, plugin="p"),
            "plugin_other": m.has_active_spans(product=PRODUCT, plugin="other"),
        }


def _control(tmp_path: Path) -> Path:
    return tmp_path / PRODUCT / ".firecube"


def _write_checkpoint(manager: ChunkManager) -> None:
    """`ChunkManager.write_checkpoint` arrives with the checkpoint module, so the row looks it up here."""
    cast(Any, manager).write_checkpoint(PRODUCT)


def _checkpoint_at_head(tmp_path: Path, driver: str = "fsspec") -> None:
    with closing(_manager(tmp_path, driver)) as writer:
        _write_checkpoint(writer)


def _head(tmp_path: Path) -> int:
    return max((int(p.stem) for p in (_control(tmp_path) / "ledger").glob("*/*.json")), default=0)


def _checkpoint_tree(tmp_path: Path) -> dict[Path, bytes]:
    return {p: p.read_bytes() for p in (_control(tmp_path) / "checkpoint").rglob("*") if p.is_file()}  # fmt: skip


def _walk(node: Any, key: str = "") -> Iterator[tuple[str, Any]]:
    yield key, node
    if isinstance(node, dict):
        for k, v in node.items():
            yield from _walk(v, str(k))
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v, key)


def _ranges_of(manifest: Any, group: str) -> list[tuple[int, int]]:
    """The covered slot ranges the manifest records for `group`: the first list of int pairs under a key named `*cover*` inside the entry of that group."""  # fmt: skip
    for key, value in _walk(manifest):
        if key == group and isinstance(value, dict):
            for inner_key, inner in _walk(value):
                if "cover" in inner_key.lower() and isinstance(inner, list) and inner:
                    return [(int(a), int(b)) for a, b in inner]
    raise AssertionError(f"the manifest records no covered ranges for group {group}")


def _plugin_count(manifest: Any, plugin: str) -> int:
    """The count of active spans the manifest records for `plugin`: under a key named `*plugin*`."""
    for key, value in _walk(manifest):
        if "plugin" in key.lower() and isinstance(value, dict) and plugin in value:
            found = value[plugin]
            if isinstance(found, int):
                return found
            return next(int(v) for _, v in _walk(found) if isinstance(v, int))
    raise AssertionError(f"the manifest records no active-span count for plugin {plugin}")


def _merged(cells: list[int]) -> list[tuple[int, int]]:
    out: list[list[int]] = []
    for a, b in sorted((8 * c, 8 * c + 8) for c in cells):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [(a, b) for a, b in out]


def _manifest_path(tmp_path: Path, n: int) -> Path:
    return _control(tmp_path) / "checkpoint" / "manifests" / f"{n // 10000:08d}" / f"{n:020d}.json"


def _referenced_blocks(tmp_path: Path, manifest_text: str) -> list[Path]:
    """The stored blocks that the manifest names, each by a digest that its stored bytes or its JSON reproduce, and whose file name ends in the first 12 digits of that same digest."""  # fmt: skip
    digests = set(re.findall(r"\b[0-9a-f]{64}\b", manifest_text))
    found = []
    for block in sorted((_control(tmp_path) / "checkpoint" / "blocks").glob("*/*/*.json.gz")):
        raw = block.read_bytes()
        candidates = [hashlib.sha256(raw).hexdigest()]
        with suppress(OSError, EOFError):
            candidates.append(hashlib.sha256(gzip.decompress(raw)).hexdigest())
        if any(d in digests and block.name.split("-")[-1].startswith(d[:12]) for d in candidates):
            found.append(block)
    return found


def _verified_checkpoint(tmp_path: Path, active: Active | None = None) -> int:
    """Follow hint, manifest and blocks; assert the chain verifies and holds content; return N.

    Structure: the hint's sha256 is the manifest's; the manifest is not empty and names every block
    it points at by a digest that the block reproduces; each such block decompresses to records.
    With `active` (the oracle at the head, so N must be the ledger head): every group with an
    active span has a referenced block that holds that span's key, the manifest's covered ranges
    per group equal the oracle's merged ranges (half-open or inclusive), and its active-span count
    for plugin `p` equals the oracle's.
    """
    root = _control(tmp_path) / "checkpoint"
    hint_path = root / "_hint.json"
    assert hint_path.is_file(), "no checkpoint/_hint.json: the checkpoint was not written"
    hint = json.loads(hint_path.read_text())
    n = int(hint["N"])
    manifest_file = _manifest_path(tmp_path, n)
    assert manifest_file.is_file(), f"the hint names checkpoint {n} but {manifest_file} is not stored"  # fmt: skip
    assert hashlib.sha256(manifest_file.read_bytes()).hexdigest() == hint["sha256"], "hint digest"
    manifest = json.loads(manifest_file.read_text())
    assert manifest, "the manifest is empty"
    referenced = _referenced_blocks(tmp_path, manifest_file.read_text())
    assert referenced, "the manifest names no block that is stored with the digest it names"
    named = {s for _, s in _walk(manifest) if isinstance(s, str) and s.endswith(".json.gz")}
    assert {Path(s).name for s in named} <= {b.name for b in referenced}, "a named block fails"
    texts = {b: gzip.decompress(b.read_bytes()).decode() for b in referenced}
    for block, text in texts.items():
        assert json.loads(text), f"block {block.name} holds no record"
    if active is None:
        return n
    assert active and n == _head(tmp_path), "the oracle needs a nonempty history at the head"
    for group in GROUPS:
        cells = sorted(c for (g, c) in active if g == group)
        if not cells:
            continue
        mine = "".join(t for b, t in texts.items() if b.parts[-3] == group)
        for cell in cells:
            key = f"span_{active[group, cell]}_single_{group}"
            assert key in mine, f"no referenced block of {group} holds {key}"
        half_open = _merged(cells)
        inclusive = [(a, b - 1) for a, b in half_open]
        assert sorted(_ranges_of(manifest, group)) in (half_open, inclusive), group
    assert _plugin_count(manifest, "p") == len(active), "manifest count of active spans"
    return n


def _referenced_block_of(tmp_path: Path, group: str) -> Path:
    manifest_file = _manifest_path(tmp_path, _verified_checkpoint(tmp_path))
    return next(b for b in _referenced_blocks(tmp_path, manifest_file.read_text()) if b.parts[-3] == group)  # fmt: skip


def _intercept(patch: pytest.MonkeyPatch, driver: str, hook: Hook) -> None:
    """Route every write call of the driver (and of its atomic writer) through `hook`.

    `hook(method, path, perform)` gets the written path (the destination of `put`) and a callable
    that makes the real call; whatever it returns is the result.
    """
    fs_class, writer_class = DRIVERS[driver]
    plan = (
        (
            fs_class,
            (
                "create_if_absent",
                "compare_replace",
                "compare_delete",
                "publish_atomic",
                "put",
                "rm",
                "open",
            ),
        ),
        (writer_class, ("write_atomic", "replace_atomic")),
    )
    for cls, names in plan:
        for name in names:
            original = getattr(cls, name)

            def wrapper(self: Any, *args: Any, _original: Any = original, _name: str = name, **kw: Any) -> Any:  # fmt: skip
                if _name == "put":
                    target = args[1] if len(args) > 1 else kw.get("dst_uri")
                else:
                    target = args[0] if args else next(iter(kw.values()), "")
                path = str(getattr(target, "path", target))

                def perform() -> Any:
                    return _original(self, *args, **kw)

                if _name == "open":
                    mode = str(args[1] if len(args) > 1 else kw.get("mode", "r"))
                    if not any(c in mode for c in "wax+"):
                        return perform()
                return hook(_name, path, perform)

            patch.setattr(cls, name, wrapper)


def _kill_checkpoint_writes(name: str, path: str, perform: Callable[[], Any]) -> Any:
    if "/.firecube/checkpoint/" in path:
        raise OSError("writer killed before its checkpoint")
    return perform()


def _grow_killed(tmp_path: Path, active: Active, count: int, start: int, driver: str, check: bool = False) -> None:  # fmt: skip
    """`count` plain runs whose writers die after the entry: no checkpoint object is written.

    Asserts after every writer that the stored checkpoint is byte for byte what it was, so a
    hint alone, a block or a partial object counts as written. With `check`, every fifth killed
    writer is followed by a comparison of every question with the oracle.
    """
    before = _checkpoint_tree(tmp_path)
    with pytest.MonkeyPatch.context() as killed:
        _intercept(killed, driver, _kill_checkpoint_writes)
        for i in range(start, start + count):
            with suppress(OSError):
                _grow(tmp_path, active, 1, start=i, driver=driver)
            assert _checkpoint_tree(tmp_path) == before, f"killed writer {i} left a checkpoint object"  # fmt: skip
            if check and (i - start) % 5 == 4:
                assert _answers(tmp_path, active, driver) == _expected(active), f"after writer {i}"


DAMAGES = [
    "block_damaged",
    "block_missing",
    "block_altered",
    "manifest_damaged",
    "manifest_missing",
    "manifest_flipped",
    "hint_damaged",
    "hint_missing",
]


@pytest.mark.parametrize("damage", DAMAGES)
def test_damaged_checkpoint_answers_as_the_full_fold_and_is_rebuilt(
    tmp_path: Path, damage: str
) -> None:
    """A block, manifest or hint that is damaged, altered or gone changes no answer, and the next writer rewrites it.

    `altered` and `flipped` stay parseable and leave the recorded digest where it was: the block's
    spans are renamed inside valid gzip JSON, the manifest's active count for the plugin is zeroed.
    """
    active: Active = {}
    _grow(tmp_path, active, 25)
    _checkpoint_at_head(tmp_path)
    assert _verified_checkpoint(tmp_path, active) == 25
    root = _control(tmp_path) / "checkpoint"
    kind = damage.split("_")[0]
    block = _referenced_block_of(tmp_path, "g0")
    block_bytes, block_json = block.read_bytes(), gzip.decompress(block.read_bytes())
    manifest_file = _manifest_path(tmp_path, 25)
    target = {"block": block, "manifest": manifest_file, "hint": root / "_hint.json"}[kind]
    if damage.endswith("missing"):
        target.unlink()
    elif damage == "block_altered":
        altered = block_json.decode().replace("span_", "zpan_")
        assert altered.encode() != block_json
        block.write_bytes(gzip.compress(altered.encode(), mtime=0))
    elif damage == "manifest_flipped":
        flipped = json.loads(manifest_file.read_text())
        for key, value in _walk(flipped):
            if "plugin" in key.lower() and isinstance(value, dict) and "p" in value:
                value["p"] = 0
        assert flipped != json.loads(manifest_file.read_text())
        manifest_file.write_text(json.dumps(flipped))
    else:
        target.write_bytes(b"\x00damaged")
    # An object that no longer parses (JSONDecodeError is a ValueError) is rejected as well.
    with pytest.raises((AssertionError, ValueError, OSError, EOFError)):
        _verified_checkpoint(tmp_path, active)  # the check that follows the chain rejects it

    assert _answers(tmp_path, active) == _expected(active), "a reader must fall back to the fold"
    _checkpoint_at_head(tmp_path)

    assert _verified_checkpoint(tmp_path, active) == 25
    if kind == "block":
        assert block.is_file(), "the damaged block is rewritten under the name it had"
        assert gzip.decompress(block.read_bytes()) == block_json, "rebuilt from its predecessor"
        assert block_bytes[:2] == block.read_bytes()[:2] == b"\x1f\x8b"
    assert _answers(tmp_path, active) == _expected(active)


@pytest.mark.parametrize("damage", ["damaged", "missing"])
def test_the_writer_of_number_20_repairs_the_damaged_block_it_reads(
    tmp_path: Path, damage: str
) -> None:
    """The writer that owes checkpoint 20 rebuilds the base block that checkpoint 10 names, with no explicit rebuild."""
    active: Active = {}
    _grow(tmp_path, active, 10)
    assert _verified_checkpoint(tmp_path, active) == 10
    block = _referenced_block_of(tmp_path, "g0")
    if damage == "missing":
        block.unlink()
    else:
        block.write_bytes(b"\x00damaged")

    _grow(tmp_path, active, 10, start=10)  # runs 11 to 20 change the blocks of g0 that were damaged

    assert _verified_checkpoint(tmp_path, active) == 20, "the hint stayed on the damaged checkpoint"
    assert _answers(tmp_path, active) == _expected(active)


def _damage_runs_bucket(tmp_path: Path, run_id: str, *, altered: bool = False) -> Path:
    """Damage the stored `~runs` bucket of `run_id` that the newest manifest names: unreadable, or valid JSON that says `events` 7 for every run in it."""
    manifest = json.loads(_manifest_path(tmp_path, _verified_checkpoint(tmp_path)).read_text())
    from firecube.core.controlplane._checkpoint import bucket_of

    block = _control(tmp_path) / manifest["records"]["~runs"][bucket_of(f"run_{run_id}")]["key"]
    if altered:
        doc = json.loads(gzip.decompress(block.read_bytes()))
        for summary in doc["summaries"].values():
            summary["events"] = 7
        block.write_bytes(gzip.compress(json.dumps(doc).encode(), mtime=0))
    else:
        block.write_bytes(b"\x00damaged")
    return block


def _ten_runs_with_a_changed_record_and_a_damaged_bucket(tmp_path: Path, *, altered: bool = False) -> Path:  # fmt: skip
    """Ten runs and their checkpoint; `run.json` of r003 changes after the fold; its bucket is damaged."""
    _grow(tmp_path, {}, 10)
    run_json = _control(tmp_path) / "runs" / "r003" / "run.json"
    run_json.write_text(json.dumps(json.loads(run_json.read_text()) | {"events": 99}))
    return _damage_runs_bucket(tmp_path, "r003", altered=altered)


def _hint_number(tmp_path: Path) -> int:
    return int(json.loads((_control(tmp_path) / "checkpoint" / "_hint.json").read_text())["N"])


def test_a_damaged_run_bucket_of_a_retried_run_does_not_stop_later_checkpoint_writes(
    tmp_path: Path,
) -> None:
    """Run r fails, is checkpointed, then completes in a new attempt; its bucket is damaged. The writers of numbers 2 and 3 succeed, and the listing is the full read's."""
    _run(tmp_path, "r", _span("g0", 80), status="failed")
    _checkpoint_at_head(tmp_path)
    _run(tmp_path, "r", _span("g0", 41))
    _damage_runs_bucket(tmp_path, "r")

    _checkpoint_at_head(tmp_path)
    assert _hint_number(tmp_path) == 2
    _run(tmp_path, "s", _span("g0", 3))
    _checkpoint_at_head(tmp_path)

    assert _hint_number(tmp_path) == _head(tmp_path) == 3
    rows = _run_rows(tmp_path)
    assert [(row[0], row[1]) for row in rows] == [("r", "complete"), ("s", "complete")]
    assert rows == _run_rows_by_the_full_read(tmp_path)


def test_a_damaged_run_bucket_of_a_run_changed_after_the_fold_does_not_stop_later_checkpoint_writes(
    tmp_path: Path,
) -> None:
    """After `run.json` of a3 changes, the bucket of a3 cannot be rebuilt to its digest; the writers of numbers 10, 11 and 12 still succeed."""
    _ten_runs_with_a_changed_record_and_a_damaged_bucket(tmp_path)

    _checkpoint_at_head(tmp_path)
    assert _hint_number(tmp_path) == 10
    for number in (11, 12):
        _grow(tmp_path, {}, 1, start=number - 1)
        _checkpoint_at_head(tmp_path)
        assert _hint_number(tmp_path) == number

    rows = _run_rows(tmp_path)
    assert [row[5] for row in rows if row[0] == "r003"] == [99]
    assert rows == _run_rows_by_the_full_read(tmp_path)


def test_the_repair_of_a_damaged_run_bucket_folds_from_entry_1_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The writer that repairs the bucket folds every entry once; the next writer starts from the repaired checkpoint."""
    _ten_runs_with_a_changed_record_and_a_damaged_bucket(tmp_path)
    caplog.set_level(logging.INFO)

    def folds_from_entry_1() -> int:
        return sum("folding from entry 1" in r.getMessage() for r in caplog.records)

    _checkpoint_at_head(tmp_path)
    repair = folds_from_entry_1()
    _grow(tmp_path, {}, 1, start=10)
    _checkpoint_at_head(tmp_path)

    assert (repair, folds_from_entry_1() - repair, _hint_number(tmp_path)) == (1, 0, 11)


@pytest.mark.parametrize("altered", [False, True], ids=["unreadable", "altered_but_valid_json"])
def test_a_reader_of_a_damaged_run_bucket_answers_by_replay_and_leaves_the_bucket_to_a_writer(
    tmp_path: Path, altered: bool
) -> None:
    """Listing runs reads the damaged bucket, refuses it by its digest, answers as the full read and writes nothing; the next writer publishes a bucket that reads."""
    block = _ten_runs_with_a_changed_record_and_a_damaged_bucket(tmp_path, altered=altered)
    damaged = block.read_bytes()

    rows = _run_rows(tmp_path)

    assert block.read_bytes() == damaged
    assert [row[5] for row in rows if row[0] == "r003"] == [99]
    assert rows == _run_rows_by_the_full_read(tmp_path)
    _checkpoint_at_head(tmp_path)
    manifest = json.loads(_manifest_path(tmp_path, 10).read_text())
    keys = [_control(tmp_path) / b["key"] for b in manifest["records"]["~runs"].values()]
    assert all(gzip.decompress(key.read_bytes()) for key in keys)
    assert _run_rows(tmp_path) == rows


def test_two_writers_of_one_checkpoint_and_a_repeated_put_leave_one_valid_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two writers at once, a third, and a block PUT that is done but reported lost, leave one valid checkpoint."""
    active: Active = {}
    _grow(tmp_path, active, 25)
    errors: list[BaseException] = []
    barrier = threading.Barrier(2)

    def write() -> None:
        try:
            with closing(_manager(tmp_path)) as writer:
                barrier.wait()
                _write_checkpoint(writer)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=write) for _ in range(2)]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert errors == []
    assert _verified_checkpoint(tmp_path, active) == 25
    before = sorted(p for p in _control(tmp_path).glob("checkpoint/**/*") if p.is_file())
    versions = [(b.parent, b.name.split("-")[0]) for b in _referenced_blocks(tmp_path, _manifest_path(tmp_path, 25).read_text())]  # fmt: skip
    assert len(versions) == len(set(versions)), "one block per group, block number and checkpoint"
    _checkpoint_at_head(tmp_path)
    assert sorted(p for p in _control(tmp_path).glob("checkpoint/**/*") if p.is_file()) == before
    assert _answers(tmp_path, active) == _expected(active)

    # An unknown outcome: the first block PUT of a new store lands and then reports an error.
    other, other_active = tmp_path / "unknown-outcome", cast(Active, {})
    _grow(other, other_active, 25)
    lost: list[str] = []

    def lose_first_block_put(name: str, path: str, perform: Callable[[], Any]) -> Any:
        result = perform()
        if "/checkpoint/blocks/" in path and not lost:
            lost.append(path)
            raise OSError("response lost after the block PUT")
        return result

    with monkeypatch.context() as patch:
        _intercept(patch, "fsspec", lose_first_block_put)
        with suppress(OSError):
            _checkpoint_at_head(other)
    assert lost, "no block PUT was made"
    _checkpoint_at_head(other)
    assert _verified_checkpoint(other, other_active) == 25
    after_retry = sorted(p for p in _control(other).glob("checkpoint/**/*") if p.is_file())
    _checkpoint_at_head(other)
    assert sorted(p for p in _control(other).glob("checkpoint/**/*") if p.is_file()) == after_retry


def test_every_tenth_number_checkpoints_a_long_tail_does_too_and_no_read_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The writer of number 10 writes a checkpoint, a writer that meets a tail over 20 writes one, a read makes no write call."""
    active: Active = {}
    _grow(tmp_path, active, 9)
    assert not (_control(tmp_path) / "checkpoint" / "_hint.json").exists()
    _grow(tmp_path, active, 1, start=9)
    assert _verified_checkpoint(tmp_path, active) == 10, "number 10 writes the checkpoint after its own commit"  # fmt: skip

    _grow_killed(tmp_path, active, 25, start=10, driver="fsspec", check=True)
    assert _head(tmp_path) == 35
    writes: list[tuple[str, str]] = []

    def record(name: str, path: str, perform: Callable[[], Any]) -> Any:
        # Only this row's store: a heartbeat that another test leaked writes under its own path.
        if str(tmp_path) in path:
            writes.append((name, path))
        return perform()

    with monkeypatch.context() as patch:
        _intercept(patch, "fsspec", record)
        assert _answers(tmp_path, active) == _expected(active)
    assert writes == [], "a question method made a write call"

    _grow(tmp_path, active, 1, start=35)
    live = _verified_checkpoint(tmp_path)
    assert live > 10 and _head(tmp_path) - live <= 20, "a tail over 20 must be ended by a writer"
    _checkpoint_at_head(tmp_path)
    assert _verified_checkpoint(tmp_path, active) == 36


def test_an_older_checkpoint_writer_finishing_late_cannot_move_the_hint_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writer paused before its hint publication, passed by a newer checkpoint, leaves the hint on the newer one."""
    active: Active = {}
    _grow_killed(tmp_path, active, 12, start=0, driver="fsspec")
    reached, release = threading.Event(), threading.Event()
    older: list[int] = []
    errors: list[BaseException] = []

    def hold_the_hint(name: str, path: str, perform: Callable[[], Any]) -> Any:
        if path.endswith("/checkpoint/_hint.json") and threading.get_ident() in older:
            reached.set()
            assert release.wait(60), "the older writer was never released"
        return perform()

    def old_writer() -> None:
        older.append(threading.get_ident())
        try:
            with closing(_manager(tmp_path)) as writer:
                _write_checkpoint(writer)
        except BaseException as exc:
            errors.append(exc)

    with monkeypatch.context() as patch:
        _intercept(patch, "fsspec", hold_the_hint)
        thread = threading.Thread(target=old_writer)
        thread.start()
        try:
            while thread.is_alive() and not reached.wait(0.1):
                pass
            assert reached.is_set(), f"the older writer never reached the hint: {errors}"
            _grow(tmp_path, active, 10, start=12)
            _checkpoint_at_head(tmp_path)
            assert json.loads((_control(tmp_path) / "checkpoint" / "_hint.json").read_text())["N"] == 22  # fmt: skip
        finally:
            release.set()
            thread.join(60)
    assert not thread.is_alive()
    assert json.loads((_control(tmp_path) / "checkpoint" / "_hint.json").read_text())["N"] == 22
    assert _verified_checkpoint(tmp_path, active) == 22


def test_a_missing_checkpoint_answers_by_the_full_replay_never_no_conflict(
    tmp_path: Path,
) -> None:
    """With no checkpoint at all the overlap and activity questions still find every active span."""
    active: Active = {}
    _grow(tmp_path, active, 25)
    _checkpoint_at_head(tmp_path)
    assert _verified_checkpoint(tmp_path, active) == 25
    shutil.rmtree(_control(tmp_path) / "checkpoint")

    answers = _answers(tmp_path, active)

    assert answers == _expected(active)
    assert answers["has_active"] and answers["windows"][("g0", 0, 8)], "a conflict was reported as none"  # fmt: skip


@pytest.mark.parametrize("shape", ["trimmed_chain", "overwrite_only"])
@pytest.mark.parametrize(
    "checkpoint_after", [1, 3], ids=["replacements_in_the_tail", "replacements_under_it"]
)
def test_block_cover_spans_over_several_blocks_and_their_overwrites_answer_as_the_fold(
    tmp_path: Path, checkpoint_after: int, shape: str
) -> None:
    """A span over three blocks and a later span that overwrites part of it answer as the full fold of every entry.

    `trimmed_chain`: rB replaces slots 96 to 303 of rA, rC slots 248 to 303 of rB. `overwrite_only`:
    rB covers no slot of its own and declares only that it overwrites slots 100 to 299 of rA.
    """
    chain = shape == "trimmed_chain"
    windows = {(0, 50): ["rA"], (100, 110): ["rB"], (260, 270): ["rC"], (400, 410): ["rA"]}
    for number, (run_id, cell, width) in enumerate([("rA", 0, 75), ("rB", 12, 26), ("rC", 31 if chain else 90, 7 if chain else 1)], 1):  # fmt: skip
        with closing(_manager(tmp_path)) as writer:
            if run_id == "rB" and not chain:
                _start(writer, tmp_path, run_id)
                writer.record_span(PRODUCT, run_id, "b", "g0", "active", meta={"group": "g0", "plugin": "p", "overwrites_index_ranges": [[100, 299]]})  # fmt: skip
                writer.record_run_terminal(product=PRODUCT, run_id=run_id, output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="complete")  # fmt: skip
            else:
                _complete(writer, tmp_path, run_id, "g0", cell, force=chain and number > 1, width=width)  # fmt: skip
        if number == checkpoint_after:
            _checkpoint_at_head(tmp_path)
    assert (_head(tmp_path), _verified_checkpoint(tmp_path)) == (3, checkpoint_after)
    shutil.copytree(tmp_path / PRODUCT, tmp_path / "fold" / PRODUCT)
    shutil.rmtree(_control(tmp_path / "fold") / "checkpoint")

    def ask(parent: Path) -> dict[str, Any]:
        with closing(_manager(parent)) as m:
            runs = {r: _signature(m.spans_of_run(product=PRODUCT, run_id=r)) for r in ("rA", "rB", "rC")}  # fmt: skip
            listed = m.list_spans(product=PRODUCT, chunk_type="span", include_replaced=True)
            near = {w: m.spans_overlapping(product=PRODUCT, group="g0", start=w[0], end=w[1]) for w in windows}  # fmt: skip
            asked = {w: sorted(_signature([s])[0][1] for s in found) for w, found in near.items()}
            return {
                "spans": sorted((s.key, s.status, s.slot_ranges) for s in listed),
                "windows": asked,
                "coverage": m.slot_coverage(product=PRODUCT),
                "runs": runs,
            }

    through_checkpoint = ask(tmp_path)

    if chain:
        assert through_checkpoint["windows"] == windows
    else:
        assert through_checkpoint["coverage"]["g0"] == ((0, 100), (300, 600), (720, 728)), through_checkpoint["coverage"]  # fmt: skip
    by_the_fold = ask(tmp_path / "fold")
    assert through_checkpoint == by_the_fold
    if checkpoint_after == 3:
        # The manifest records the slots the fold covers, the overwritten ones left out.
        half_open = [tuple(pair) for pair in by_the_fold["coverage"]["g0"]]
        recorded = sorted(_ranges_of(json.loads(_manifest_path(tmp_path, 3).read_text()), "g0"))
        assert recorded in (half_open, [(a, b - 1) for a, b in half_open])


def test_checkpoint_lag_25_killed_writers_change_no_answer_and_one_live_writer_ends_it(
    tmp_path: Path,
) -> None:
    """25 writers die between their entry and their checkpoint; every answer stays the fold's, and one live writer writes one."""
    active: Active = {}
    _grow_killed(tmp_path, active, 25, start=0, driver="fsspec", check=True)
    assert _checkpoint_tree(tmp_path) == {}, "a killed writer left a checkpoint object"

    _grow(tmp_path, active, 1, start=25)

    checkpoint = _verified_checkpoint(tmp_path)
    assert (_head(tmp_path), checkpoint > 0, _head(tmp_path) - checkpoint <= 20) == (26, True, True)
    assert _answers(tmp_path, active) == _expected(active)


@pytest.fixture(scope="module")
def prior_runs(tmp_path_factory: pytest.TempPathFactory) -> dict[int, Path]:
    """Directories that each hold a store of 1010 and 2010 completed runs (no span), built once.

    1010 and 2010 leave the checkpoint and the tail at the same offset of a shard (the number is
    10 modulo 1000 in both), so their reader costs must be equal; a copy of one goes to each row.
    """
    base = tmp_path_factory.mktemp("prior-runs")
    stores: dict[int, Path] = {}
    with pytest.MonkeyPatch.context() as patch:
        _pin_heartbeats(patch)
        manager = _manager(base)
        for n in range(2010):
            run = {"product": PRODUCT, "run_id": f"f{n:04d}", "output_path": "", "size": 0}
            manager.record_run_started(**run, output_format="zarr", meta={"plugin": "p"})
            manager.record_run_terminal(**run, output_format="zarr", meta={"plugin": "p"}, status="complete")  # fmt: skip
            if n + 1 == 1010:
                manager.close()
                stores[1010] = base.with_name(base.name + "-1010")
                shutil.copytree(base, stores[1010])
                manager = _manager(base)
        manager.close()
    stores[2010] = base
    return stores


@pytest.mark.parametrize("driver", sorted(DRIVERS))
@pytest.mark.parametrize("scenario", ["after_block_rebuild", "after_lag"])
def test_checkpoint_reader_cost_is_flat_in_prior_runs_once_the_checkpoint_is_whole(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior_runs: dict[int, Path],
    driver: str,
    scenario: str,
) -> None:
    """After a block is rebuilt, or after a lag ends, a reader makes the same driver calls and lists the same names at 1010 and at 2010 prior runs, within the healthy formula.

    The formula is 2 (hint, manifest) + 1 block + 1 shard listing + 2 per tail entry (the entry and
    a run read) + 3 for the constant reads of the question (`schema.json`, the product label,
    the head). Equality is exact: a call or a listed name that grows with the prior runs fails it.
    """
    log = count_driver_requests(monkeypatch, *DRIVERS[driver], root=tmp_path)
    cost: dict[int, tuple[int, int, int, int, int]] = {}
    for size, store in prior_runs.items():
        base, active = tmp_path / str(size), cast(Active, {})
        shutil.copytree(store, base)
        if scenario == "after_lag":
            _grow_killed(base, active, 25, start=0, driver=driver)
            _grow(base, active, 1, start=25, driver=driver)
        else:
            _grow(base, active, 26, driver=driver)
            _checkpoint_at_head(base, driver)
            _referenced_block_of(base, "g0").write_bytes(b"\x00damaged")
            _checkpoint_at_head(base, driver)
        checkpoint = _verified_checkpoint(base)
        with closing(_manager(base, driver)) as reader:
            log.clear()
            found = reader.spans_overlapping(product=PRODUCT, group="g0", start=0, end=8)
            calls, names = sum(log.values()), sum(len(listed) for _, listed in log.listed)
        assert _signature(found) == _expected(active)["windows"][("g0", 0, 8)]
        tail = _head(base) - checkpoint
        assert calls <= 2 + 1 + 1 + 2 * tail + 3, (size, dict(log), tail)
        cost[size] = (calls, names, tail, checkpoint % 1000, _head(base) % 1000)
    assert cost[1010][2:] == cost[2010][2:], f"the offsets differ, the costs are not comparable: {cost}"  # fmt: skip
    assert cost[1010][0] == cost[2010][0], f"driver calls grow with prior runs: {cost}"
    assert cost[1010][1] == cost[2010][1], f"listed names grow with prior runs: {cost}"


@pytest.mark.parametrize("seed", [3, 11])
def test_equivalence_random_histories_answer_as_the_full_fold_at_every_checkpoint_position(
    tmp_path: Path, seed: int
) -> None:
    """200 entries over two groups with replacements, deletes, abandons and failures: each question equals the oracle."""
    rng, active = random.Random(seed), cast(Active, {})
    for i in range(200):
        group, cell, run_id = rng.choice(GROUPS), rng.choice(CELLS), f"r{i:03d}"
        kind = rng.choices(["plain", "delete", "abandon", "failed"], [7, 1.5, 1, 1])[0]
        with closing(_manager(tmp_path)) as m:
            if kind == "plain":
                _complete(m, tmp_path, run_id, group, cell, force=(group, cell) in active)
                active[group, cell] = run_id
            elif kind == "delete" and active:
                (g, c), run = rng.choice(sorted(active.items()))
                m.mark_chunks_replaced([f"span_{run}_single_{g}"], PRODUCT, time.time())
                del active[g, c]
            else:
                _start(m, tmp_path, run_id)
                m.record_span(PRODUCT, run_id, "b", group, "active", coverage=_coverage(group, cell), meta={"group": group, "plugin": "p"})  # fmt: skip
                if kind == "abandon":
                    m.abandon_run(product=PRODUCT, run_id=run_id, reason="killed writer")
                else:
                    m.record_run_terminal(product=PRODUCT, run_id=run_id, output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="failed", error="boom")  # fmt: skip
        if i % 10 in (9, 0):  # the entry that takes a multiple of 10, and the one after it
            assert _answers(tmp_path, active) == _expected(active), f"entry {i + 1}"
            assert i < 9 or _head(tmp_path) - _verified_checkpoint(tmp_path) <= 10, f"entry {i + 1}"  # fmt: skip
    assert _head(tmp_path) >= 200, "every one of the 200 steps takes a ledger number"
    _checkpoint_at_head(tmp_path)
    assert _verified_checkpoint(tmp_path, active) == _head(tmp_path)


def _span(group: str | None, cell: int | None = None, width: int = 1, status: str = "active", cover: SpanCoverage | None = None, **meta: Any) -> dict[str, Any]:  # fmt: skip
    """The keywords of one `record_span`: `cell` and `width` give the slots, `meta` adds to the plugin."""
    cover = cover or (None if cell is None else _coverage(group or "g0", cell, width))
    return {"group": group, "status": status, "coverage": cover, "meta": {"plugin": "p", **meta}}


def _raw(ranges: list[list[int]]) -> SpanCoverage:
    return SpanCoverage(group="g0", arrays=["g0/v"], time_index_ranges=ranges, time_min="2024-01-01T00:00:00Z", time_max="2024-01-01T23:00:00Z")  # fmt: skip


def _run(tmp_path: Path, run_id: str, *spans: dict[str, Any], status: str = "complete") -> None:
    """A run that records `spans` and ends as `status`, in a manager of its own."""
    with closing(_manager(tmp_path)) as m:
        _start(m, tmp_path, run_id)
        for index, span in enumerate(spans):
            m.record_span(PRODUCT, run_id, f"b{index}", **span)
        error = "boom" if status == "failed" else None
        m.record_run_terminal(product=PRODUCT, run_id=run_id, output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status=status, error=error)  # fmt: skip


def _whole(tmp_path: Path, run_id: str, cell: int, width: int, *, force: bool = False) -> None:
    with closing(_manager(tmp_path)) as m:
        _complete(m, tmp_path, run_id, "g0", cell, force=force, width=width)


def _remove(tmp_path: Path, key: str) -> None:
    with closing(_manager(tmp_path)) as m:
        m.mark_chunks_replaced([key], PRODUCT, time.time())


def _asked(parent: Path, windows: tuple[tuple[int, int], ...]) -> dict[str, Any]:
    with closing(_manager(parent)) as m:
        view = lambda spans: sorted((s.key, s.slot_ranges) for s in spans)  # noqa: E731
        return {
            "all": view(m.list_spans(product=PRODUCT)),
            "every": view(m.list_spans(product=PRODUCT, include_replaced=True)),
            "spans": view(m.list_spans(product=PRODUCT, chunk_type="span")),
            "of_run": view(m.spans_of_run(product=PRODUCT, run_id="rX")),
            "windows": {
                w: view(m.spans_overlapping(product=PRODUCT, group="g0", start=w[0], end=w[1]))
                for w in windows
            },
            "coverage": m.slot_coverage(product=PRODUCT),
            "active": [m.has_active_spans(product=PRODUCT, plugin=p) for p in (None, "p", "q")],
        }


def _recorded(tmp_path: Path, run_id: str, batch: str, group: str, ranges: list[list[int]], **meta: Any) -> None:  # fmt: skip
    """A run of one span, named by `run_id`, `batch` and `group`, over slots `ranges`; it completes."""
    cover = SpanCoverage(group=group, arrays=["v"], time_index_ranges=ranges)
    with closing(_manager(tmp_path)) as m:
        _start(m, tmp_path, run_id)
        m.record_span(PRODUCT, run_id, batch, group, "active", coverage=cover, meta=meta)
        m.record_run_terminal(product=PRODUCT, run_id=run_id, output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="complete", error=None)  # fmt: skip


_WIDE = (0, 31)  # cells 0 to 30: slots 0 to 247, one span of run rA
Shape = tuple[list[Callable[[Path], None]], tuple[tuple[int, int], ...], Callable[[dict[str, Any]], bool]]  # fmt: skip
SHAPES: dict[str, Shape] = {  # (the steps, the windows asked, what the answer must hold)
    # No string group: the checkpoint cannot place the span, the readers must still list it.
    "span_without_group": (
        [lambda t: _whole(t, "rP", 0, 1), lambda t: _run(t, "rX", _span(None, 5))],
        ((40, 48),),
        lambda a: any(k.startswith("span_rX_") for k, _ in a["all"]) and a["active"][1],
    ),
    # A listed span that is failed or skipped is stored: cover and activity count it.
    "failed_and_skipped_spans_are_covered": (
        [
            lambda t: _whole(t, "rP", 0, 1),
            lambda t: _run(
                t, "rF", _span("g0", 80, status="failed"), _span("g1", 80, status="skipped")
            ),
            lambda t: _run(t, "rQ", _span("g1", 3, status="failed", plugin="q")),
        ],
        ((640, 648),),
        lambda a: (
            a["coverage"] == {"g0": ((0, 8), (640, 648)), "g1": ((24, 32), (640, 648))}
            and a["active"][2]
        ),
    ),
    "inverted_slots": (
        [
            lambda t: _whole(t, "rP", 0, 1),
            lambda t: _run(t, "rM", _span("g0", cover=_raw([[9, 3]]))),
        ],
        ((0, 8), (3, 9)),
        lambda a: any(k.startswith("span_rM_") for k, _ in a["all"]),
    ),
    "negative_slots": (
        [
            lambda t: _whole(t, "rP", 0, 1),
            lambda t: _run(t, "rM", _span("g0", cover=_raw([[-5, -1]]))),
        ],
        ((-5, 0), (0, 8)),
        lambda a: any(k.startswith("span_rM_") for k, _ in a["all"]),
    ),
    # Entries outside the asked window (0, 8) change the span found inside it.
    "entry_outside_the_window_trims_the_span": (
        [lambda t: _whole(t, "rA", *_WIDE), lambda t: _whole(t, "rB", 10, 11, force=True)],
        ((0, 8),),
        lambda a: a["windows"][0, 8] == [("span_rA_single_g0", ((0, 80), (168, 248)))],
    ),
    "entry_outside_the_window_overwrites_the_span": (
        [
            lambda t: _whole(t, "rA", *_WIDE),
            lambda t: _run(
                t,
                "rC",
                _span(
                    "g0", overwrites_index_ranges=[[200, 230]], replaces_index_ranges=[[200, 230]]
                ),
            ),
        ],
        ((0, 8),),
        lambda a: a["windows"][0, 8] == [("span_rA_single_g0", ((0, 200), (231, 248)))],
    ),
    # The removal of an overwriter gives its slots back to the span it overwrote: the entry that
    # removes it must reach those slots, so a question about them finds the span again.
    "removing_an_overwriter_reaches_the_slots_it_overwrote": (
        [
            lambda t: _whole(t, "rA", 0, 75),
            lambda t: _run(
                t,
                "rB",
                _span(
                    "g0",
                    50,
                    overwrites_index_ranges=[[100, 299]],
                    replaces_index_ranges=[[100, 299]],
                ),
            ),
            lambda t: _remove(t, "span_rB_b0_g0"),
        ],
        ((150, 160),),
        lambda a: a["windows"][150, 160] == [("span_rA_single_g0", ((0, 600),))],
    ),
    # rB cuts every slot of rA. The removal of rA copies a span with no slot left (footprint
    # {"g0": []}); removing rB later must not give rA its slots back: rA is replaced.
    "an_overwriter_removed_after_the_span_it_cut_to_nothing_was_removed": (
        [
            lambda t: _whole(t, "rA", 0, 4),
            lambda t: _run(
                t,
                "rB",
                _span(
                    "g0", None, overwrites_index_ranges=[[0, 31]], replaces_index_ranges=[[0, 31]]
                ),
            ),
            lambda t: _remove(t, "span_rA_single_g0"),
            lambda t: _remove(t, "span_rB_b0_g0"),
        ],
        ((0, 8),),
        lambda a: a["all"] == [] and a["coverage"] == {} and a["windows"][0, 8] == [],
    ),
}


@pytest.mark.parametrize("checkpoint_at", ["first", "penultimate", "last"])
@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_a_checkpoint_reader_answers_as_the_full_fold_for_each_shape_the_probe_found(
    tmp_path: Path, shape: str, checkpoint_at: str
) -> None:
    """The questions answer as the fold of every entry, with the checkpoint after the first, the next to last or the last entry.

    The oracle is a copy of the store without `checkpoint/`: the full fold. Each shape also states what
    the answer must hold, so that two equal wrong answers do not pass.
    """
    steps, windows, holds = SHAPES[shape]
    at = {"first": 1, "penultimate": max(len(steps) - 1, 1), "last": len(steps)}[checkpoint_at]
    for number, step in enumerate(steps, 1):
        step(tmp_path)
        if number == at:
            with suppress(Exception):  # a store with a span the checkpoint cannot place refuses one
                _checkpoint_at_head(tmp_path)
    shutil.copytree(tmp_path / PRODUCT, tmp_path / "fold" / PRODUCT)
    shutil.rmtree(_control(tmp_path / "fold") / "checkpoint", ignore_errors=True)

    through_checkpoint = _asked(tmp_path, windows)

    assert through_checkpoint == _asked(tmp_path / "fold", windows)
    assert holds(through_checkpoint), through_checkpoint


@pytest.mark.parametrize("checkpoint_after_the_first_span_too", [True, False])
def test_a_span_that_takes_the_key_of_another_leaves_the_checkpoint_answering_as_the_unfiltered_fold(
    tmp_path: Path, checkpoint_after_the_first_span_too: bool
) -> None:
    """Run "a", batch "b", group "c_d" and run "a_b", batch "c", group "d" share the key `span_a_b_c_d`.

    The first overwrites slots 5 to 9 of a seed span; the second takes its key. The reference is the
    fold of every winning entry with no footprint filter, so the seed span is whole again. The history
    holds a checkpoint after the first span as well as after the second, or one after the second only.
    """
    _recorded(tmp_path, "seed", "single", "c_d", [[0, 20]])
    _recorded(tmp_path, "a", "b", "c_d", [[100, 109]], overwrites_index_ranges=[[5, 9]])
    if checkpoint_after_the_first_span_too:
        _checkpoint_at_head(tmp_path)
    _recorded(tmp_path, "a_b", "c", "d", [[1000, 1009]])
    _checkpoint_at_head(tmp_path)

    with closing(_manager(tmp_path)) as fast, closing(_manager(tmp_path)) as fold:

        def full_fold(_product: str, **_: Any) -> Any:
            entries = fold.repo.ledger(PRODUCT).entries()
            won, records = winners(entries), {}
            for entry in entries:
                if entry.puts_spans_in_effect and won.get(entry.key) == entry:
                    apply_events(records, fold.repo._read_entry_events(PRODUCT, entry), fold.repo.log)  # fmt: skip
            return _apply_overwrite_ranges_to_active_coverage(records)

        fold.repo._projection._load_current_state = full_fold  # type: ignore[method-assign]
        fold.repo.checkpoint_summary = lambda *a, **kw: None  # type: ignore[method-assign]

        def ask(m: ChunkManager) -> tuple[list[tuple[str, Any]], Any]:
            found = m.spans_overlapping(product=PRODUCT, group="c_d", start=5, end=10)
            return [(s.key, s.slot_ranges) for s in found], m.slot_coverage(product=PRODUCT)

        overlap = [("span_seed_single_c_d", ((0, 21),))]
        coverage = {"c_d": ((0, 21),), "d": ((1000, 1010),)}

        assert ask(fold) == (overlap, coverage)
        assert {s.key for s in fold.list_spans(product=PRODUCT)} == {"span_seed_single_c_d", "span_a_b_c_d"}  # fmt: skip
        assert ask(fast) == (overlap, coverage)


def test_footprint_of_the_entry_that_removes_an_overwriter_names_the_slots_it_overwrote(
    tmp_path: Path,
) -> None:
    """Removing the span that overwrote slots 100 to 299 gives them back, so the entry's footprint holds them."""
    for step in SHAPES["removing_an_overwriter_reaches_the_slots_it_overwrote"][0]:
        step(tmp_path)

    entry = json.loads(max((_control(tmp_path) / "ledger").glob("*/*.json")).read_text())

    assert entry["kind"] == "replace"
    assert any(first <= 100 and last >= 299 for first, last in entry["footprint"]["g0"]), entry


@pytest.mark.parametrize(
    ("where", "spans", "holds"),
    [
        ("none", False, False),
        ("under", False, False),
        ("under", True, True),
        ("tail", False, False),
        ("tail", True, True),
        ("no_checkpoint", True, True),
    ],
    ids=lambda v: str(v),
)
def test_failed_run_question_says_true_whenever_a_failed_run_recorded_spans(
    tmp_path: Path, where: str, spans: bool, holds: bool
) -> None:
    """With a checkpoint the answer is False unless a failed run recorded spans; with none it is never False for one."""
    active: Active = {}
    failed = [_span("g0", 80)] if spans else []
    if where == "no_checkpoint":
        _grow(tmp_path, active, 3)
        _run(tmp_path, "rF", *failed, status="failed")
    elif where == "under":
        _grow(tmp_path, active, 4)
        _run(tmp_path, "rF", *failed, status="failed")
        _grow(tmp_path, active, 5, start=4)
    else:
        _grow(tmp_path, active, 10)
        if where == "tail":
            _run(tmp_path, "rF", *failed, status="failed")
    assert (_head(tmp_path) >= 10) == (where != "no_checkpoint")

    with closing(_manager(tmp_path)) as m:
        assert m.failed_runs_may_hold_spans(product=PRODUCT) is holds


@pytest.mark.parametrize("rebuild", ["explicit", "automatic"])
@pytest.mark.parametrize("stored", ["skipped_only", "active_and_skipped"])
def test_a_manifest_of_the_old_recorder_still_counts_skipped_spans_and_is_rebuilt(
    tmp_path: Path, stored: str, rebuild: str
) -> None:
    """A manifest with no `summary` and no `failed` counted active spans only; readers answer as the fold, and a rebuild makes it current."""
    mixed = stored == "active_and_skipped"
    if mixed:
        _run(tmp_path, "r0", _span("g0", 0))
    _run(tmp_path, "r1", _span("g0", 3, status="skipped"))
    _checkpoint_at_head(tmp_path)
    path = _manifest_path(tmp_path, _head(tmp_path))
    doc = json.loads(path.read_text())
    for key in ("summary", "failed", "self"):
        doc.pop(key)
    cover = [[0, 8]] if mixed else []
    doc["plugins"], doc["active_spans"] = ({"p": 1}, 1) if mixed else ({}, 0)
    doc["groups"]["g0"]["cover"] = cover
    for block in doc["groups"]["g0"]["blocks"].values():
        block["slots"] = cover
    doc["self"] = hashlib.sha256(json.dumps(doc, separators=(",", ":")).encode()).hexdigest()
    path.write_text(json.dumps(doc, separators=(",", ":")))
    hint_path = _control(tmp_path) / "checkpoint" / "_hint.json"
    hint = json.loads(hint_path.read_text()) | {"sha256": hashlib.sha256(path.read_bytes()).hexdigest()}  # fmt: skip
    hint_path.write_text(json.dumps(hint, separators=(",", ":")))

    def by_the_fold(name: str) -> dict[str, Any]:
        shutil.copytree(tmp_path / PRODUCT, tmp_path / name / PRODUCT)
        shutil.rmtree(_control(tmp_path / name) / "checkpoint")
        return _asked(tmp_path / name, ((0, 8),))

    old = _asked(tmp_path, ((0, 8),))
    assert old == by_the_fold("fold")
    assert old["active"][1] and old["coverage"]["g0"] == (((0, 8), (24, 32)) if mixed else ((24, 32),))  # fmt: skip

    if rebuild == "explicit":
        _checkpoint_at_head(tmp_path)
    else:
        _grow(tmp_path, {}, 10 - _head(tmp_path), start=2)
    current = json.loads(_manifest_path(tmp_path, _verified_checkpoint(tmp_path)).read_text())
    assert "summary" in current and "failed" in current
    assert _asked(tmp_path, ((0, 8),)) == by_the_fold("fold-after")


def test_a_key_moved_to_another_group_after_a_checkpoint_leaves_the_old_group_empty(
    tmp_path: Path,
) -> None:
    """Run r records `span_r_b_x_g` in group g; after a checkpoint it records the same key in group x_g."""
    for batch, group, ranges in (("b_x", "g", [[0, 9]]), ("b", "x_g", [[100, 109]])):
        with closing(_manager(tmp_path)) as m:
            _start(m, tmp_path, "r")
            cover = SpanCoverage(group=group, arrays=["v"], time_index_ranges=ranges)
            m.record_span(PRODUCT, "r", batch, group, "active", coverage=cover, meta={"plugin": "p"})  # fmt: skip
            m.record_run_terminal(product=PRODUCT, run_id="r", output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="complete")  # fmt: skip
        if group == "g":
            _checkpoint_at_head(tmp_path)
    shutil.copytree(tmp_path / PRODUCT, tmp_path / "fold" / PRODUCT)
    shutil.rmtree(_control(tmp_path / "fold") / "checkpoint")

    def ask(parent: Path) -> dict[str, Any]:
        with closing(_manager(parent)) as m:
            return {g: sorted((s.key, s.slot_ranges) for s in m.list_spans(product=PRODUCT, group=g)) for g in ("g", "x_g")}  # fmt: skip

    through_checkpoint = ask(tmp_path)

    assert through_checkpoint == ask(tmp_path / "fold")
    assert through_checkpoint == {"g": [], "x_g": [("span_r_b_x_g", ((100, 110),))]}


@pytest.mark.parametrize("driver", sorted(DRIVERS))
def test_cost_an_absent_run_bucket_costs_the_calls_of_a_present_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str
) -> None:
    """A tail entry whose `~runs` bucket the checkpoint lacks costs a reader the same calls and names as one whose bucket it holds."""
    from itertools import count

    from firecube.core.controlplane._checkpoint import bucket_of

    twin = next(f"u{i}" for i in count() if bucket_of(f"run_u{i}") == bucket_of("run_tail"))
    log = count_driver_requests(monkeypatch, *DRIVERS[driver], root=tmp_path)
    cost: dict[str, tuple[int, int]] = {}
    for name, first in (("present", twin), ("absent", "p0")):
        home = tmp_path / name
        for cell, run_id in enumerate([first, *(f"p{i}" for i in range(1, 10)), "tail"]):
            with closing(_manager(home, driver)) as m:
                _complete(m, home, run_id, "g0", cell, force=False)
        assert _head(home) - _verified_checkpoint(home) == 1, "the tail is not one entry"
        held = (_control(home) / "checkpoint" / "blocks" / "~runs" / bucket_of("run_tail")).is_dir()
        assert held == (name == "present"), f"the bucket of the tail run is held: {held}"
        with closing(_manager(home, driver)) as reader:
            log.clear()
            found = reader.spans_overlapping(product=PRODUCT, group="g0", start=80, end=88)
            cost[name] = (sum(log.values()), sum(len(names) for _, names in log.listed))
        assert [(s.meta or {}).get("run_id") for s in found] == ["tail"]
    assert cost["absent"] == cost["present"], cost


def _two_attempts(tmp_path: Path, *, first_completes: bool) -> None:
    """Attempt 1 of run id `r` records a span; attempt 2 restarts `r` and fails with none."""
    with closing(_manager(tmp_path)) as first, closing(_manager(tmp_path)) as second:
        _start(first, tmp_path, "r")
        first.record_span(PRODUCT, "r", "b0", **_span("g0", 80))
        if first_completes:
            first.record_run_terminal(product=PRODUCT, run_id="r", output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="complete")  # fmt: skip
        else:  # the attempt dies after a flush put its span in storage
            first.repo._writer(PRODUCT, "r").flush()
        _start(second, tmp_path, "r")  # the restart abandons attempt 1
        second.record_run_terminal(product=PRODUCT, run_id="r", output_path="", output_format="zarr", size=0, meta={"plugin": "p"}, status="failed", error="attempt 2")  # fmt: skip


@pytest.mark.parametrize("case", ["abandoned_under", "abandoned_tail", "completed_then_failed"])
def test_failed_run_question_counts_a_run_id_whose_earlier_attempt_recorded_a_span(
    tmp_path: Path, case: str
) -> None:
    """The run directory of `r` holds attempt 1's span, so the question says True, under a checkpoint or in the tail, and the guard names the span."""
    active: Active = {}
    if case == "abandoned_tail":
        _grow(tmp_path, active, 10)
    _two_attempts(tmp_path, first_completes=case == "completed_then_failed")
    if case != "abandoned_tail":
        _grow(tmp_path, active, 12)
    assert _head(tmp_path) >= 10

    with closing(_manager(tmp_path)) as m:
        spans = m.list_spans(product=PRODUCT, chunk_type="span", status="active", include_replaced=True, meta={"plugin": "p"})  # fmt: skip
        held = [s.key for s in spans if (s.meta or {}).get("run_id") == "r"]
        guard = ResumeGuard(plugin_name="p", chunk_manager=m, log=logging.getLogger("g1"), slice_meta_keys=())  # fmt: skip
        named = [s.key for s in guard._active_failed_run_spans(product=PRODUCT, plugin_filter={"plugin": "p"})]  # fmt: skip
        assert held and named == held
        assert m.failed_runs_may_hold_spans(product=PRODUCT) is True


def test_a_manifest_of_summary_2_is_not_trusted_and_the_next_writer_rebuilds_it(
    tmp_path: Path,
) -> None:
    """Summary 2 counted a failed run by its own footprint, so its count says no span for `r`; a reader must read on, and the next checkpoint is the current summary version."""
    from firecube.core.controlplane._checkpoint import SUMMARY_VERSION

    _two_attempts(tmp_path, first_completes=False)
    _checkpoint_at_head(tmp_path)
    path = _manifest_path(tmp_path, _head(tmp_path))
    doc = json.loads(path.read_text())
    doc.pop("self")
    doc["summary"], doc["failed"] = 2, 0
    doc["self"] = hashlib.sha256(json.dumps(doc, separators=(",", ":")).encode()).hexdigest()
    path.write_text(json.dumps(doc, separators=(",", ":")))
    hint_path = _control(tmp_path) / "checkpoint" / "_hint.json"
    hint = json.loads(hint_path.read_text()) | {"sha256": hashlib.sha256(path.read_bytes()).hexdigest()}  # fmt: skip
    hint_path.write_text(json.dumps(hint, separators=(",", ":")))

    with closing(_manager(tmp_path)) as m:
        assert m.failed_runs_may_hold_spans(product=PRODUCT) is True
    _grow(tmp_path, {}, 10 - _head(tmp_path))
    current = json.loads(_manifest_path(tmp_path, _verified_checkpoint(tmp_path)).read_text())
    assert (current["summary"], current["failed"] > 0) == (SUMMARY_VERSION, True)
    with closing(_manager(tmp_path)) as m:
        assert m.failed_runs_may_hold_spans(product=PRODUCT) is True


def _run_rows(parent: Path) -> list[tuple[Any, ...]]:
    """What `list_runs` says of each run, by run id; `run_dir` names the copy, so it stays out."""
    with closing(_manager(parent)) as m:
        row = attrgetter(
            "run_id", "status", "started_at", "updated_at", "completed_at", "events", "parts",
            "error", "slot_range", "slot_group", "timestamps_skipped",
        )  # fmt: skip
        return sorted(row(r) for r in m.list_runs(product=PRODUCT))


def _run_rows_by_the_full_read(tmp_path: Path) -> list[tuple[Any, ...]]:
    """The same rows from a copy of the store that has no checkpoint, so every `run.json` is read."""
    shutil.copytree(tmp_path / PRODUCT, tmp_path / "fold" / PRODUCT)
    shutil.rmtree(_control(tmp_path / "fold") / "checkpoint")
    return _run_rows(tmp_path / "fold")


def test_the_run_listing_from_summaries_has_the_rows_of_the_full_read_for_every_run_state(
    tmp_path: Path,
) -> None:
    """Complete, failed, abandoned, replaced and started runs, before and after a checkpoint, list as the full read lists them."""
    _run(tmp_path, "r0", _span("g0", 0))
    _run(tmp_path, "r1", _span("g0", 1), status="failed")
    with closing(_manager(tmp_path)) as m:
        _start(m, tmp_path, "r2")
        m.record_span(PRODUCT, "r2", "b0", **_span("g0", 2))
        m.abandon_run(product=PRODUCT, run_id="r2", reason="stopped")
    for marker in (_control(tmp_path) / "attempts").glob("r2~*.json"):
        marker.unlink()  # the sweep has retired the abandoned attempt
    _checkpoint_at_head(tmp_path)
    _whole(tmp_path, "r3", 0, 1, force=True)  # replaces the span of r0
    _run(tmp_path, "r4", _span("g0", 3), status="failed")
    with closing(_manager(tmp_path)) as m:
        _start(m, tmp_path, "r5")  # no terminal entry

    rows = _run_rows(tmp_path)

    states = {row[0]: row[1] for row in rows}
    ended = {"r0": "complete", "r1": "failed", "r2": "abandoned", "r3": "complete", "r4": "failed"}
    assert states == {**ended, "r5": "started"}
    assert rows == _run_rows_by_the_full_read(tmp_path)


def test_a_manifest_of_summary_4_lists_runs_by_the_full_read_and_the_next_writer_rebuilds_it(
    tmp_path: Path,
) -> None:
    """A version-4 writer keeps no run summaries, so the stored ones may be stale; the listing reads `run.json`, and the next checkpoint holds summaries again."""
    from firecube.core.controlplane._checkpoint import SUMMARY_VERSION

    _run(tmp_path, "r0", _span("g0", 80))
    _run(tmp_path, "r1", _span("g0", 41))
    _checkpoint_at_head(tmp_path)
    path = _manifest_path(tmp_path, _head(tmp_path))
    doc = json.loads(path.read_text())
    doc.pop("self")
    doc["summary"] = 4
    doc["self"] = hashlib.sha256(json.dumps(doc, separators=(",", ":")).encode()).hexdigest()
    path.write_text(json.dumps(doc, separators=(",", ":")))
    hint_path = _control(tmp_path) / "checkpoint" / "_hint.json"
    hint = json.loads(hint_path.read_text()) | {"sha256": hashlib.sha256(path.read_bytes()).hexdigest()}  # fmt: skip
    hint_path.write_text(json.dumps(hint, separators=(",", ":")))
    run_json = _control(tmp_path) / "runs" / "r0" / "run.json"
    run_json.write_text(json.dumps(json.loads(run_json.read_text()) | {"events": 99}))

    old = _run_rows(tmp_path)

    assert [row[5] for row in old if row[0] == "r0"] == [99]
    assert old == _run_rows_by_the_full_read(tmp_path)
    _grow(tmp_path, {}, 10 - _head(tmp_path), start=2)
    current = json.loads(_manifest_path(tmp_path, _verified_checkpoint(tmp_path)).read_text())
    assert current["summary"] == SUMMARY_VERSION
    expected = [row for row in _run_rows(tmp_path) if row[0] in ("r0", "r1")]
    run_json.unlink()  # a summarized run no longer needs its record to be listed
    assert [row for row in _run_rows(tmp_path) if row[0] in ("r0", "r1")] == expected
    assert [row[5] for row in expected if row[0] == "r0"] == [99]


def test_a_run_whose_run_json_lags_its_entry_is_listed_from_run_json_once_it_catches_up(
    tmp_path: Path,
) -> None:
    """A checkpoint written while `run.json` still says less than the entry does keeps no summary of that run, so the listing shows `run.json` as it is read, before and after it catches up."""
    _run(tmp_path, "r0", _span("g0", 80))
    _run(tmp_path, "r1", _span("g0", 41))
    run_json = _control(tmp_path) / "runs" / "r1" / "run.json"
    caught_up = run_json.read_text()
    lagging = {k: v for k, v in json.loads(caught_up).items() if k != "completed_at"}
    run_json.write_text(json.dumps(lagging | {"status": "started", "events": 0}))
    _checkpoint_at_head(tmp_path)

    before = _run_rows(tmp_path)
    run_json.write_text(caught_up)
    after = _run_rows(tmp_path)

    assert [row[5] for row in before if row[0] == "r1"] == [0]
    (r1,) = (row for row in after if row[0] == "r1")
    assert (r1[1], r1[4] is not None, r1[5]) == ("complete", True, 3)
    assert after == _run_rows_by_the_full_read(tmp_path)
