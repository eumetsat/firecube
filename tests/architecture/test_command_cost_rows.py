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

"""Gate for the rule that a command's storage requests do not grow with the number of prior runs.

New file because no architecture test enumerates the CLI commands against cost tests;
``test_cli_boundary.py`` checks imports and module shape.

1. Every command of the Click tree of ``firecube`` has exactly one row: ``COST_TESTED`` (the
   test ids it names exist, are collected by the CI selection and carry none of its excluded
   markers), ``PERMANENT`` (the command reads the whole history by its job) or
   ``DEFERRED_V020`` (it reads it through a full scan until v0.2.0). A command with no row, and
   a row with no command, fail. The tree is read from the registered ``.commands`` of each
   group, so a command that a plugin adds under ``firecube.plugin_cli`` is never walked and the
   result does not depend on what is installed. Two more classes follow, both added to the
   plan to record how a command is shown flat: ``NO_HISTORY_READ`` (proved, item 3) and
   ``NO_HISTORY_OBSERVED`` (observed, item 4).
2. The collection methods and the full-scan primitives that read the whole history are called
   only from the rows of ``_CALLERS``, found by AST over ``src/firecube``. A new caller fails;
   a row that matches nothing fails, so the table only shrinks.
3. A ``NO_HISTORY_READ`` command has no path from its callback to a function that calls one of
   those names. The proof is a call graph over ``src/firecube``, kept conservative: it may
   report a path that cannot run, and never misses one the rules below can see.

   * Nodes are functions, nested ones and methods included, and the module body.
   * Starts are the callback of the command, every ``__wrapped__`` level beneath it, the callback
     of each group above it (the root group's own callback is not one), and the module body of
     the command's innermost callback (its option callbacks).
   * ``obj.name`` reaches a method only of a class that the reached code mentions, or whose
     subclass it mentions; a function passed by keyword is reached only when reached code calls
     that keyword's name, except the keywords click and the standard library call themselves.
     These narrowing rules are not proved sound for future code.
   * A bare name resolves to a nested function, a module-level function, or an import, followed
     through re-exports. A class gives an edge to its ``__init__``, ``__post_init__``,
     ``__enter__``, ``__exit__`` and ``__call__``.
   * ``alias.name`` on an imported module resolves in that module. Any other ``obj.name``
     resolves to every function or method called ``name`` in ``src/firecube``, since the type of
     ``obj`` is unknown.
   * A mention counts as a call, so a function passed as a value is reached by whoever passes it.
   * Not followed: a name defined nowhere in ``src/firecube`` (library code), a call through a
     string (``getattr`` with a name, ``importlib``, entry points), and a module body run by an
     import. A plugin's own code is outside the tree.
4. A ``NO_HISTORY_OBSERVED`` command has a path in that graph, because a ``ChunkManager`` that
   the command builds makes every method name reachable. It is exempt from the static check
   and guarded by a dynamic row instead: ``CliRunner`` runs it on a small cube, with every
   definition of a whole-history name wrapped by a recorder, on a store of the ledger layout and
   on one turned back to the old layout; the run must succeed and call none. A command that
   writes to the old layout upgrades it first, with one scan of the run directories
   (``LegacyUpgrade.run``): that scan, once, is the only call allowed, and the same command
   run again on the upgraded store calls none. A scan that finds no run (a fresh target) is not
   a read. This is observed on one cube, not proved: a store or option the row does not build
   may read more. Narrower than the command names: ``snapshot diff`` compares a snapshot with
   itself, ``zarr index rebuild`` finds the record unchanged, and ``archive restore`` restores
   a ledger archive into a fresh target on both layouts.
"""

from __future__ import annotations

import ast
import functools
import importlib
import inspect
import json
import re
import shutil
import subprocess
import sys
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import click
import pytest
from click.testing import CliRunner

from firecube.cli.main import cli

pytestmark = pytest.mark.architecture

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SRC_ROOT = _REPO_ROOT / "src" / "firecube"
_CI_SELECTION = "not slow and not s3 and not docs_static and not snapshot and not race"
_COST_FILE = "tests/unit/test_resume_guard_enforce_op_counts.py"
_COST_TEST = (
    f"{_COST_FILE}::test_cost_of_a_path_is_the_same_at_any_ledger_shard_and_within_its_formula"
)


def _cost(path: str) -> str:
    """The row of one path at a ledger tail of 20 entries on the fsspec driver."""
    return f"{_COST_TEST}[cost_{path}-fsspec-tail20]"


COST_TESTED: dict[str, tuple[str, ...]] = {
    "ingest": (
        _cost("slot_range"),
        _cost("force_reingest"),
        _cost("refused_rerun"),
        f"{_COST_FILE}::test_resume_append_makes_the_same_driver_calls_at_any_history_size[fsspec]",
    ),
    "zarr slots": (_cost("zarr_slots"),),
    "chunks list": (_cost("chunks_list"),),
    "chunks runs list": (
        f"{_COST_FILE}::test_runs_list_requests_stay_under_a_ceiling_that_ignores_history_length[fsspec-tail20]",
    ),
    "chunks delete": (_cost("chunks_delete"),),
}
PERMANENT = frozenset(
    {"archive create", "release list", "snapshot list"}
    # They walk the store by their job; the cost grows with the payload, not with the runs.
    | {"catalog intake", "parquet validate", "release export", "release verify"}
    | {"zarr compare", "zarr preallocate", "zarr validate"}
)
# Observed, not proved, by ``test_observed_commands_call_no_whole_history_read``.
NO_HISTORY_OBSERVED = frozenset(
    {
        "advise batch-size",
        "advise compliance",
        "archive restore",
        "parquet consolidate",
        "release show",
        "snapshot diff",
        "snapshot show",
        "zarr consolidate-time-coord",
        "zarr index rebuild",
        "zarr index show",
        "zarr index verify",
        "zarr metadata consolidate",
        "zarr multires",
    }
)
# Proved by ``test_no_history_read_commands_have_no_path_to_a_whole_history_read``.
NO_HISTORY_READ = frozenset(
    {
        "archive info",
        "archive list",
        "archive validate",
        "completion",
        "plugins create",
        "plugins describe",
        "plugins explain",
        "plugins install",
        "plugins list",
        "plugins uninstall",
        "zarr metadata revisions",
    }
)
DEFERRED_V020 = frozenset(
    {
        # Each reads the whole run history through a collection method or a full scan:
        "adopt",  # _scan_runs
        "chunks delete-span",  # delete_span_plan lists every span (list_spans); no bounded query yet
        "snapshot take",  # list_snapshots
        "release diff",  # _list_run_journals, through the applied metadata revisions
        "zarr metadata list",  # _scan_runs and _list_run_journals: one read per prior run
        # The four commands of the compaction family list runs through the records view:
        "chunks compact rebuild",
        "chunks compact status",
        "chunks snapshots rebuild",
        "chunks snapshots status",
        "chunks claims clear",
        "chunks claims list",
        "chunks runs abandon",
        "release create",
        "snapshot restore",
        "zarr metadata apply",
        "zarr metadata set",
        "zarr rechunk",
        "zarr upgrade",
    }
)

# Whole-history reads. The names are matched on every attribute or name in ``src/firecube``.
_COLLECTION_METHODS = frozenset(
    {"list_runs", "list_spans", "list_chunks", "list_releases", "list_snapshots"}
    | {"held_claims", "list_claims"}
)
_FULL_SCANS = frozenset(
    {"_list_run_entries", "_scan_runs", "scan_runs", "_list_run_journals", "_load_history_records"}
    | {"_replay_ledger_state", "_replay_completed_runs", "scan_run_entries"}
    # The replay of every block: ``_scope_blocks`` reads all of them for an unscoped question.
    | {"_scope_blocks", "_read_blocks"}
)
# A recursive ``find`` of the product root: a ``.find(...)`` call outside the storage drivers
# whose first argument names a root, target, product or store. The AST cannot tell the product
# root from another URI, so the match is by name.
_ROOT_WORDS = ("root", "target", "product", "store")
# Keywords under which click or the standard library call a function themselves.
_CALLED_BY_LIBRARIES = frozenset(
    {"callback", "type", "default", "target", "key", "default_factory", "initializer", "func", "fn"}
)
_DRIVERS = "core/filesystem/"

# One row per caller: "path below src/firecube | enclosing scope | names called there".
_CALLER_ROWS = """
    _api/chunks.py | ProductChunks.delete_span_plan | list_spans
    _api/parquet.py | _list_parquet_files | find
    cli/chunks/_claims.py | list_cmd | held_claims
    cli/chunks/_runs.py | list_cmd | list_runs
    cli/release/_inspect.py | list_cmd | list_releases
    cli/snapshot/_inspect.py | list_cmd | list_snapshots
    core/archive/_common.py | clear_target_through | find
    core/archive/store/check.py | listed_keys | find
    core/archive/tensogram/controlplane_codec.py | serialize_controlplane | held_claims, list_runs, list_spans
    core/controlplane/_checkpoint.py | _scope_blocks | _read_blocks
    core/controlplane/_checkpoint.py | load_state | _scope_blocks
    core/controlplane/_upgrade.py | LegacyUpgrade.run | scan_run_entries | the one-time scan of the first write on a store of the old layout; no steady-state read
    core/controlplane/manager.py | ChunkManager._run_entries | scan_run_entries | the scan behind _scan_runs and _list_run_journals
    core/controlplane/repo.py | ManifestRepository.scan_runs | scan_run_entries | the full scan itself
    core/controlplane/repo.py | ManifestRepository.unfinished_runs | scan_run_entries | an old-layout store is scanned until its first write upgrades it
    core/controlplane/_projection.py | ManifestProjection._load_current_state | _replay_completed_runs
    core/controlplane/_projection.py | ManifestProjection._load_ledger_state | _replay_ledger_state
    core/controlplane/_projection.py | ManifestProjection._replay_ledger_state | _replay_ledger_state
    core/controlplane/_projection.py | ManifestProjection.list_chunks | _load_history_records
    core/controlplane/_projection.py | ManifestProjection.list_runs | _list_run_entries
    core/controlplane/_projection.py | ManifestProjection.parse_manifest | list_chunks
    core/controlplane/_wal_writer.py | ManifestWalWriter._refuse_changed_since | list_chunks | the commit-time ledger head lookup of chunks delete, a bounded lookup that the delete cost row allows
    core/controlplane/_wal_writer.py | _RemovalPlanner.plan | list_chunks
    core/controlplane/claims.py | FilesystemClaimService.list_stale_claims | list_claims
    core/controlplane/deletion.py | DeletionEngine._find_collateral_spans | list_chunks
    core/controlplane/deletion.py | DeletionEngine._refuse_stale_plan | list_chunks | the stale-plan ledger head lookup of chunks delete, a bounded lookup that the delete cost row allows
    core/controlplane/deletion.py | DeletionEngine.create_deletion_plan | list_chunks
    core/controlplane/deletion.py | DeletionEngine.delete_spans | list_chunks
    core/controlplane/inventories.py | build_digest_inventory | find
    core/controlplane/manager.py | ChunkManager._build_run_started_at_lookup | list_runs
    core/controlplane/manager.py | ChunkManager._journaled | _list_run_journals, scan_runs
    core/controlplane/manager.py | ChunkManager._scan_runs | scan_runs
    core/controlplane/manager.py | ChunkManager.has_active_spans | list_spans
    core/controlplane/manager.py | ChunkManager.has_control_plane | scan_runs
    core/controlplane/manager.py | ChunkManager.has_runs | list_runs
    core/controlplane/manager.py | ChunkManager.latest_key_writes | scan_runs
    core/controlplane/manager.py | ChunkManager.list_runs | list_runs
    core/controlplane/manager.py | ChunkManager.list_spans | list_chunks
    core/controlplane/manager.py | ChunkManager.list_spans_with_duplicates | list_chunks
    core/controlplane/manager.py | ChunkManager.slot_coverage | list_spans
    core/controlplane/manager.py | ChunkManager.spans_of_run | list_chunks
    core/controlplane/manager.py | ChunkManager.spans_overlapping | list_chunks
    core/controlplane/manager.py | ChunkManager.time_coverage_summary | list_spans
    core/controlplane/metadata_snapshots.py | take_snapshot_for_product | list_snapshots
    core/controlplane/repo.py | ManifestRepository._load_history_records | _load_history_records
    core/controlplane/repo.py | ManifestRepository._projected_run_entries | _list_run_entries
    core/controlplane/repo.py | ManifestRepository.list_chunks | list_chunks
    core/controlplane/repo.py | ManifestRepository.list_claims | list_claims
    core/controlplane/repo.py | ManifestRepository.list_runs | list_runs
    core/controlplane/repo.py | _remove_tree_literally | find
    core/intake.py | discover_parquet_catalog_groups | find
    core/product/records.py | ProductRecords.held_claims | held_claims
    core/product/records.py | ProductRecords.list_releases | list_releases
    core/product/records.py | ProductRecords.list_runs | list_runs
    core/product/records.py | ProductRecords.list_snapshots | list_snapshots
    core/product/records.py | ProductRecords.list_spans | list_spans
    core/zarr/scrub.py | run_scrub | list_spans
    core/zarr/validation.py | _StorageFilesystemStore.list | find
    core/zarr/validation.py | _discover_arrays_with_fs | find
    core/zarr/validation.py | _discover_groups_with_fs | find
    ingestor/runtime/output_guard.py | require_empty_data_target | find
    ingestor/runtime/recording.py | _list_prior_active_spans_for_replacement | list_chunks
    ingestor/runtime/resume_guard.py | ResumeGuard._active_failed_run_spans | list_spans
    ingestor/runtime/resume_guard.py | ResumeGuard._check_completed_spans_for_slot_overlap | list_spans
    ingestor/runtime/resume_guard.py | ResumeGuard._enforce | list_spans
    ingestor/runtime/resume_guard.py | ResumeGuard._failed_run_ids | list_runs | NAMED EXCEPTION: the refused plain rerun is flat in prior runs except while a failed run still holds listed spans; it then reads the whole history
    maintenance/archive/incremental.py | _journaled_archives | _list_run_journals, _scan_runs
    maintenance/archive/incremental.py | _recorded_archive | list_releases
    maintenance/release/create.py | _resume_state | list_releases
    maintenance/zarr/_journal.py | _history | _list_run_journals, _scan_runs
    maintenance/zarr/metadata/adopt.py | _is_product | _scan_runs
    maintenance/zarr/metadata/revision_history.py | undone_revisions | _list_run_journals
    maintenance/zarr/rechunk/guarantee.py | _pins | list_releases, list_snapshots
    maintenance/zarr/rechunk/guarantee.py | _require_complete_source | _list_run_journals
    maintenance/zarr/rechunk/journal.py | _find_record | _list_run_journals
    maintenance/zarr/rechunk/journal.py | _target_state | _scan_runs, find
    maintenance/zarr/rechunk/publish.py | _remove_payload_temporaries.temporaries | find
    maintenance/zarr/upgrade/upgrade.py | _started_unjournaled | _scan_runs
"""
_PARSED = [row.split(" | ") for row in _CALLER_ROWS.strip().splitlines()]
_CALLERS: dict[str, frozenset[str]] = {
    f"{path.strip()} | {scope.strip()}": frozenset(names.strip().split(", "))
    for path, scope, names, *_ in _PARSED
}
# A row may end with the reason it stays; a named exception to the cost rule says so.
_REASONS = {f"{path.strip()} | {scope.strip()}": why for path, scope, _, *why in _PARSED if why}


def _commands() -> dict[str, tuple[Any, ...]]:
    """Each command of the tree, with its callback and the callbacks of the groups above it."""

    def walk(group: click.Group, prefix: tuple[str, ...], above: tuple[Any, ...]) -> dict:
        found: dict[str, tuple[Any, ...]] = {}
        for name, command in group.commands.items():
            callbacks = (*above, command.callback)
            if isinstance(command, click.Group):
                found |= walk(command, (*prefix, name), callbacks)
            else:
                found[" ".join((*prefix, name))] = callbacks
        return found

    return walk(cli, (), ())


def test_every_cli_command_has_one_cost_row_and_every_row_has_a_command() -> None:
    commands = set(_commands())
    classes = {
        "COST_TESTED": set(COST_TESTED),
        "PERMANENT": PERMANENT,
        "DEFERRED_V020": DEFERRED_V020,
        "NO_HISTORY_READ": NO_HISTORY_READ,
        "NO_HISTORY_OBSERVED": NO_HISTORY_OBSERVED,
    }
    rows = [name for names in classes.values() for name in names]
    unclassified, stale = sorted(commands - set(rows)), sorted(set(rows) - commands)
    assert not unclassified, f"commands with no cost row, add one: {unclassified}"
    assert not stale, f"rows of commands that no longer exist, delete them: {stale}"
    twice = sorted({n for n in rows if rows.count(n) > 1})
    assert not twice, f"commands in two classes: {twice}"


def test_cost_tested_rows_name_tests_that_the_ci_selection_collects() -> None:
    """A named test must exist, and it must survive the CI selection (no slow, s3, ... marker)."""
    named = {test for tests in COST_TESTED.values() for test in tests}
    files = sorted({test.partition("::")[0] for test in named})

    def collect(*select: str) -> set[str]:
        command = [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-o",
            "addopts=",
            *select,
        ]
        done = subprocess.run(
            [*command, "-p", "no:cacheprovider", *files],
            cwd=_REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert done.returncode in (0, 5), done.stdout[-2000:] + done.stderr[-2000:]
        return {line for line in done.stdout.splitlines() if "::" in line}

    existing, selected = collect(), collect("-m", _CI_SELECTION)
    missing = sorted(named - existing)
    excluded = sorted((named & existing) - selected)
    assert not missing, f"named tests that do not exist or do not collect: {missing}"
    assert not excluded, f"named tests that the CI selection deselects: {excluded}"


Node = tuple[str, str]  # (dotted module, qualified scope; "<module>" for the module body)


@dataclass
class _Index:
    """What one pass over ``src/firecube`` records, keyed by node."""

    files: dict[str, str] = field(default_factory=dict)  # dotted module -> path below src/firecube
    defs: set[Node] = field(default_factory=set)  # functions, methods and classes
    classes: set[Node] = field(default_factory=set)
    methods: dict[Node, dict[str, Node]] = field(default_factory=lambda: defaultdict(dict))
    imports: dict[str, dict[str, tuple[str, str | None]]] = field(default_factory=dict)
    refs: dict[Node, list[tuple[str, str | None]]] = field(default_factory=dict)  # (name, receiver)
    sinks: dict[Node, set[str]] = field(default_factory=dict)  # whole-history names used there
    called: dict[Node, set[str]] = field(default_factory=dict)  # names called there, no leading _
    passed: dict[Node, list[tuple[str, str]]] = field(default_factory=dict)  # (keyword, name)


class _Scan(ast.NodeVisitor):
    def __init__(self, ix: _Index, module: str, is_package: bool) -> None:
        self.ix, self.module, self.is_package, self.scope = ix, module, is_package, []
        self.imports = ix.imports.setdefault(module, {})
        self.passed: set[int] = set()  # ids of function names passed by keyword

    @property
    def node(self) -> Node:
        return self.module, ".".join(self.scope) or "<module>"

    def _def(self, node: ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        if self.scope:  # a nested function or method is reachable from its definer
            self.ix.refs.setdefault(self.node, []).append((node.name, None))
        parent = self.node
        self.scope.append(node.name)
        self.ix.defs.add(self.node)
        if isinstance(node, ast.ClassDef):
            self.ix.classes.add(self.node)
        elif parent in self.ix.classes:
            self.ix.methods[parent][node.name] = self.node
        if not isinstance(node, ast.ClassDef):
            node.returns = None  # annotations name types; they run nothing
        self.generic_visit(node)
        self.scope.pop()

    visit_ClassDef = visit_FunctionDef = visit_AsyncFunctionDef = _def  # type: ignore[assignment]

    def visit_arg(self, node: ast.arg) -> None:
        """A parameter annotation runs nothing."""

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self.visit(node.target)
        if node.value is not None:
            self.visit(node.value)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            top = alias.name if alias.asname else alias.name.split(".")[0]
            self.imports[alias.asname or top] = (top, None)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        base = node.module or ""
        if node.level:
            package = self.module if self.is_package else self.module.rpartition(".")[0]
            for _ in range(node.level - 1):
                package = package.rpartition(".")[0]
            base = f"{package}.{base}" if base else package
        for alias in node.names:
            self.imports[alias.asname or alias.name] = (base, alias.name)

    def _note(self, name: str) -> None:
        self.ix.sinks.setdefault(self.node, set()).add(name)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr in _COLLECTION_METHODS | _FULL_SCANS:
            self._note(node.attr)
        receiver = node.value.id if isinstance(node.value, ast.Name) else None
        self.ix.refs.setdefault(self.node, []).append((node.attr, receiver))
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id in _COLLECTION_METHODS | _FULL_SCANS:
            self._note(node.id)
        if id(node) not in self.passed:
            self.ix.refs.setdefault(self.node, []).append((node.id, None))

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        called = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
        if called:
            self.ix.called.setdefault(self.node, set()).add(called.lstrip("_"))
        for keyword in node.keywords:
            if (
                keyword.arg
                and isinstance(keyword.value, ast.Name)
                and keyword.arg not in _CALLED_BY_LIBRARIES
            ):
                self.passed.add(id(keyword.value))
                entry = (keyword.arg.lstrip("_"), keyword.value.id)
                self.ix.passed.setdefault(self.node, []).append(entry)
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "find"
            and node.args
            and any(word in ast.unparse(node.args[0]).lower() for word in _ROOT_WORDS)
            and not self.module.startswith("firecube.core.filesystem.")
        ):
            self._note("find")
        self.generic_visit(node)


@functools.cache
def _index() -> _Index:
    ix = _Index()
    for path in sorted(_SRC_ROOT.rglob("*.py")):
        parts = path.relative_to(_SRC_ROOT.parent).with_suffix("").parts
        package = parts[-1] == "__init__"
        module = ".".join(parts[:-1] if package else parts)
        ix.files[module] = path.relative_to(_SRC_ROOT).as_posix()
        _Scan(ix, module, package).visit(ast.parse(path.read_text(encoding="utf-8")))
    return ix


def _targets(ix: _Index, node: Node, name: str, receiver: str | None) -> set[Node] | None:
    """The nodes that a mention of ``name`` in ``node`` reaches; None when only its name is known."""

    def symbol(module: str, sym: str, depth: int = 0) -> set[Node]:
        if (module, sym) in ix.defs:
            return {(module, sym)}
        if depth < 5 and sym in ix.imports.get(module, {}):
            module2, sym2 = ix.imports[module][sym]
            return symbol(module2, sym2, depth + 1) if sym2 else set()
        return set()

    module, scope = node
    imported = ix.imports[module].get(receiver or name)
    if receiver is None:
        parts = [] if scope == "<module>" else scope.split(".")
        for end in range(len(parts), 0, -1):
            if (module, ".".join([*parts[:end], name])) in ix.defs:
                return {(module, ".".join([*parts[:end], name]))}
        if found := symbol(module, name):
            return found
        return symbol(imported[0], imported[1]) if imported and imported[1] else set()
    if imported and imported[1] is None:
        return symbol(imported[0], name)
    if imported and f"{imported[0]}.{imported[1]}" in ix.files:
        return symbol(f"{imported[0]}.{imported[1]}", name)
    return None


def _path_to_history_read(callbacks: tuple[Any, ...]) -> list[str] | None:
    """The chain from a command to a function that calls a whole-history name, or None.

    ``obj.name`` reaches ``name`` only on a class that the reached code mentions, or whose
    subclass it mentions (class bodies mention their bases), and on every dunder of such a class.
    """
    ix = _index()
    starts: list[Node] = []
    innermost = callbacks[-1]
    for callback in callbacks:
        while callback is not None:
            starts.append((callback.__module__, callback.__qualname__.replace(".<locals>.", ".")))
            innermost, callback = callback, getattr(callback, "__wrapped__", None)
    starts.append((innermost.__module__, "<module>"))  # the command's own option callbacks
    assert any(start in ix.defs for start in starts), f"no start of {starts} is a function in src"
    before: dict[Node, Node | None] = dict.fromkeys(starts)
    queue = deque(starts)
    live: set[Node] = set()
    wanted: set[str] = set()
    called: set[str] = set()
    pending: dict[str, list[tuple[Node, Node]]] = {}

    def reach(target: Node, source: Node) -> None:
        if target not in before:
            before[target] = source
            queue.append(target)

    while queue:
        node = queue.popleft()
        if node in ix.sinks:
            chain = [node]
            while (previous := before[chain[-1]]) is not None:
                chain.append(previous)
            return [f"{m.removeprefix('firecube.')}:{s}" for m, s in reversed(chain)] + sorted(
                ix.sinks[node]
            )
        if node in ix.classes:
            live.add(node)
            for name, method in ix.methods[node].items():
                if name in wanted or name.startswith("__"):
                    reach(method, node)
        for key in ix.called.get(node, set()) - called:
            called.add(key)
            for target, source in pending.pop(key, ()):
                reach(target, source)
        for key, name in ix.passed.get(node, ()):
            for target in _targets(ix, node, name, None) or ():
                if key in called:
                    reach(target, node)
                else:
                    pending.setdefault(key, []).append((target, node))
        for name, receiver in ix.refs.get(node, ()):
            targets = _targets(ix, node, name, receiver)
            for target in targets or ():
                reach(target, node)
            if targets is None and name not in wanted:
                wanted.add(name)
                for cls in live:
                    if method := ix.methods[cls].get(name):
                        reach(method, node)
    return None


def _callers() -> dict[str, set[str]]:
    ix = _index()
    return {f"{ix.files[m]} | {scope}": set(names) for (m, scope), names in ix.sinks.items()}


def test_no_history_read_commands_have_no_path_to_a_whole_history_read() -> None:
    commands = _commands()
    paths = {name: _path_to_history_read(commands[name]) for name in sorted(NO_HISTORY_READ)}
    reached = {name: " -> ".join(path) for name, path in paths.items() if path}
    assert not reached, f"commands marked NO_HISTORY_READ that may read the history: {reached}"


def _spy_on_history_reads(patch: pytest.MonkeyPatch) -> list[str]:
    """Wrap every definition of a whole-history name in ``src/firecube``; each call is recorded.

    A call made while the upgrade of an old-layout store runs is recorded as ``upgrading``: the
    one-time scan of the first write, which is not a read in steady state.
    """
    calls: list[str] = []
    upgrading: list[bool] = []
    legacy = importlib.import_module("firecube.core.controlplane._upgrade").LegacyUpgrade
    upgrade_run = legacy.run

    def run_upgrade(*args: Any, **kw: Any) -> Any:
        upgrading.append(True)
        try:
            return upgrade_run(*args, **kw)
        finally:
            upgrading.pop()

    patch.setattr(legacy, "run", run_upgrade)
    for module, qualified in sorted(_index().defs):
        *path, name = qualified.split(".")
        if name not in _COLLECTION_METHODS | _FULL_SCANS:
            continue
        owner = importlib.import_module(module)
        for part in path:
            owner = getattr(owner, part)
        original = inspect.getattr_static(owner, name)
        assert inspect.isfunction(original), f"{module}:{qualified} is not a plain function"

        def spy(
            *args: Any,
            _call: Any = original,
            _label: str = qualified,
            _scan: bool = name == "scan_run_entries",
            **kw: Any,
        ) -> Any:
            label = f"upgrading: {_label}" if upgrading else _label
            if not _scan:
                calls.append(label)
            result = _call(*args, **kw)
            # A scan of a run directory that holds no run reads no history (a fresh target).
            if _scan and (result[0] or result[1]):
                calls.append(label)
            return result

        patch.setattr(owner, name, spy)
    return calls


# The observed commands that write to a store of the old layout, so that it upgrades first.
_UPGRADING_COMMANDS = frozenset(
    {"zarr consolidate-time-coord", "zarr index rebuild", "zarr metadata consolidate"}
    | {"zarr multires"}
)
# A control that proves the recorder sees a whole-history read. The status filter ``damaged``
# is answered by reading every run record, so it calls ``list_runs`` on any store whatever the
# default listing reads (the default listing answers from the checkpoint summary).
_CONTROL = "chunks runs list --status damaged"


def _prepare(command: str, tmp: Path, cube: Path) -> tuple[list[str], int, str]:
    """Build what ``command`` needs beside the cube; return its argv, exit code and output marker."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    import xarray as xr
    import zarr
    from tests.unit.test_resume_guard_enforce_op_counts import DIRECT_PLUGIN

    target = ["--target", cube.as_uri()]

    def ok(*argv: str) -> None:
        done = CliRunner().invoke(cli, list(argv))
        assert done.exit_code == 0, f"setup {argv}: {done.output}"

    if command == "advise batch-size":
        return ["advise", "batch-size", *target, "-g", "data"], 0, "Recommended"
    if command == "advise compliance":
        return ["advise", "compliance", "--profile", "cf-18", *target, "-g", "data"], 1, "Summary"
    if command == "archive restore":
        archive = (tmp / "a.zip").as_uri()
        ok("archive", "create", *target, "--archive", archive)
        restored = (tmp / "restored.zarr").as_uri()
        return ["archive", "restore", "--archive", archive, "--target", restored], 0, "restored"
    if command == "parquet consolidate":
        (tmp / "pq").mkdir()
        pq.write_table(pa.table({"a": [1, 2, 3]}), tmp / "pq" / "part.parquet")
        shutil.copytree(cube / ".firecube", tmp / "pq" / ".firecube")
        out = (tmp / "out.parquet").as_uri()
        return ["parquet", "consolidate", "--target", (tmp / "pq").as_uri(), "-o", out], 0, "output"
    if command == "release show":
        ok(
            "release",
            "create",
            "1.0",
            *target,
            "--output",
            (tmp / "r.zip").as_uri(),
            "--yes-i-really-mean-it",
        )
        return ["release", "show", *target], 0, "Artifact"
    if command in ("snapshot show", "snapshot diff"):
        ok("snapshot", "take", *target)
        ok("snapshot", "take", *target)
        words = ["show", "latest"] if command == "snapshot show" else ["diff", "latest", "latest"]
        return (
            ["snapshot", *words, *target],
            0,
            "v3_group" if "show" in command else "No differences",
        )
    if command == "zarr consolidate-time-coord":
        epoch, second = np.datetime64("2024-01-01", "ns"), np.timedelta64(1, "s")
        group = zarr.open_group(str(cube), mode="r+").require_group("data")
        group.create_array(
            "timestamp",
            data=epoch + np.arange(1000) * second,
            chunks=(1,),
            dimension_names=("timestamp",),
            overwrite=True,
        )
        return (
            ["zarr", "consolidate-time-coord", *target, "--time-dim", "timestamp"],
            0,
            "chunks \\(1,\\) -> \\(256,\\)",
        )
    if command == "zarr index rebuild":
        return (
            ["zarr", "index", "rebuild", *target, "--plugin", DIRECT_PLUGIN, "--product-name", "p"],
            0,
            "unchanged",
        )
    if command in ("zarr index show", "zarr index verify"):
        return ["zarr", "index", command.split()[-1], *target], 0, "regular_time|VERIFIED"
    if command == "zarr metadata consolidate":
        zarr.consolidate_metadata(str(cube))
        return ["zarr", "metadata", "consolidate", *target], 0, "wrote zarr.json"
    if command == "zarr multires":
        grid = np.arange(0, 2, 0.5)
        dataset = xr.Dataset(
            {"v": (("lat", "lon"), np.ones((4, 4)))}, coords={"lat": grid, "lon": grid}
        )
        shutil.rmtree(cube / "data")
        dataset.to_zarr(str(cube), group="data", mode="w", zarr_format=3, consolidated=False)
        return ["zarr", "multires", *target, "-g", "data", "-r", "1.0"], 0, "multires/1.0deg"
    assert command == _CONTROL, command
    return ["chunks", "runs", "list", "--status", "damaged", *target], 0, "No runs found"


@pytest.mark.parametrize("layout", ["ledger", "old"])
@pytest.mark.parametrize("command", [*sorted(NO_HISTORY_OBSERVED), _CONTROL])
def test_observed_commands_call_no_whole_history_read(
    command: str, layout: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The command runs to its result on a small cube and calls no whole-history name.

    The cube is made by the fixture plugin with three runs. The old layout is the cube turned
    back to v0.1.8's, after the setup of the command and before the command itself. A command
    that writes upgrades that store first, with one scan of the run directories. That scan is
    the only call allowed, once, and the same command run again on the upgraded store calls
    nothing: steady state reads no history.
    """
    from tests.unit.test_resume_guard_enforce_op_counts import _as_v2, _cube_with_prior_runs

    cube, _ = _cube_with_prior_runs(tmp_path, 3)
    calls = _spy_on_history_reads(monkeypatch)
    argv, exit_code, marker = _prepare(command, tmp_path, cube)
    if layout == "old":
        _as_v2(cube)
    calls.clear()
    done = CliRunner().invoke(cli, argv, env={"FIRECUBE_STORAGE_TYPE": "local"})
    assert done.exit_code == exit_code, done.output
    assert re.search(marker, done.output), done.output
    if command == _CONTROL:
        assert calls, "the recorder saw no read: it records nothing"
        return
    upgrade_scan = ["upgrading: WalReader.scan_run_entries"]
    writes_old_store = layout == "old" and command in _UPGRADING_COMMANDS
    assert calls == (upgrade_scan if writes_old_store else []), (command, calls)
    if calls:
        schema = json.loads((cube / ".firecube" / "schema.json").read_text())
        assert schema["schema_version"] == "v3", "the scan was the upgrade, so the store is v3"
        calls.clear()
        CliRunner().invoke(cli, argv, env={"FIRECUBE_STORAGE_TYPE": "local"})
        assert not calls, f"{command} reads the history again after the upgrade: {calls}"


def test_whole_history_reads_are_called_only_from_the_allowlist() -> None:
    found = _callers()
    new = sorted(
        f"{row} | {sorted(names)}"
        for row, names in found.items()
        if names - _CALLERS.get(row, frozenset())
    )
    stale = sorted(
        f"{row} | {sorted(names)}"
        for row, names in _CALLERS.items()
        if names - found.get(row, set())
    )
    assert not new, f"new callers of a whole-history read, ask a question method instead: {new}"
    assert not stale, f"allowlist rows that match nothing, delete them: {stale}"
    named = {row for row, why in _REASONS.items() if why[0].startswith("NAMED EXCEPTION")}
    assert named == {"ingestor/runtime/resume_guard.py | ResumeGuard._failed_run_ids"}, named
