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

"""Cubes written by an older release and by main keep reading as they were read before.

Characterisation tests: they pass on the tree they were captured against (commit 36b4e660)
and must stay green after the run-record classifier and the maintenance lifecycle change.
A failure means an operator's existing cube reads, lists, appends, releases or sweeps
differently than it did.

A new module holds them because ``tests/architecture/test_wal_schema_backward_compat.py``
is frozen and its golden fixture holds neither a ``run.json`` nor a cube.

Each cube is written by the CLI of the tree at tag ``v0.1.8`` or at the pinned ``main``
commit 67129a9d, with that tree's own fixture plugin (``tests/helpers/older_release.py``). The tree under test then
runs one command on a copy of the cube. What the command prints and leaves in ``.firecube``
is normalised and compared with the golden files under
``tests/integration/golden/run_record_backward_compat/``.

Normalisation replaces only what changes from one cube build to the next, and it keeps the
relations between values. Run ids become ``<shape>#<n>``, and every sha256 becomes
``sha#<n>`` in order of first use, so a reference to another run or another object differs
from the recorded one. A float or ISO time that the cube already held before the command
becomes ``<F<rank>>`` or ``<I<rank>>`` by its order among the cube's own times, so a
historical record that is rewritten differs; a time the command made is ``<NEW>``. The
``epoch`` of an index is a fixed coordinate and stays as it is. Every size and digest in a
metadata manifest or release inventory is first checked against the bytes it describes; the
test fails on a row that disagrees. Then the size of a file that carries a run-time stamp
becomes ``<SIZE>``, because it differs between cube builds, and every other size stays.
Run listings are sorted.

A golden file stores, per document, the sha256 of its canonical normalised JSON and a short
summary. A mismatch prints the normalised document.

One difference from the recorded 36b4e660 cells is expected and stated here, not recorded:
the first writer of this version on a cube written before the ledger upgrades it to layout
``ledger-v1``. After an append ingest, a release create or a stale sweep the cube therefore
holds the keys ``ledger/``, ``checkpoint/`` and ``attempts/`` under ``.firecube/``, the fence run
``ledger-upgrade``, a ``schema.json`` that names the layout, and the fields ``attempt`` and
``ledger_number`` in the ``run.json`` of a run that this version wrote; the segments of such a run
are named ``events-<attempt>-<NNNNN>.jsonl``, and a release inventory lists the new keys as
more rows. For those commands the test first requires that the cube held none of the keys before
the command, then removes exactly them from the observed state and compares what is left with the
unchanged recorded cell. A second difference, or a key that is missing, still fails. The other
commands write nothing of the layout and are compared as recorded.

The ``main`` cube is written by the commit its golden file records as its writer, so a moving
branch never changes the cube. To move to a tree that already writes the ledger, recapture the
``main`` cells from that commit, change the pin and drop this exception for them.

To recapture, run ``FIRECUBE_RECAPTURE_GOLDEN=<commit> uv run pytest <this module> -m
"slow or not slow"`` in a tree whose ``src`` is that commit. The run refuses any other tree,
refuses a command that does not exit 0, writes the commit and the writer commits of the
cubes into the golden files, and runs no comparison.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from tests.helpers.older_release import (
    assert_tree_is_commit,
    current_tree,
    release_tree,
    resolve_commit,
    run_cli,
)

pytestmark = [pytest.mark.integration, pytest.mark.slow]

GOLDEN_DIR = Path(__file__).parent / "golden" / "run_record_backward_compat"
RECAPTURE = os.environ.get("FIRECUBE_RECAPTURE_GOLDEN", "")
PLUGIN = "direct_zarr_capable_test_plugin"
STORAGE_FLAGS = ["--storage-type", "local", "--storage-driver", "fsspec"]
CUBE_REFS = {"v0.1.8": "v0.1.8", "main": "67129a9d856a78b51d06e9e4e308d23d1ebc8388"}
COMMANDS = (
    "runs_list_json",
    "runs_list_table",
    "append_ingest",
    "release_create",
    "stale_runs_list_json",
    "stale_sweep",
)
STALE_COMMANDS = {"stale_runs_list_json", "stale_sweep"}
CONTENT_ADDRESSED_PREFIXES = ("metadata/", "releases/inventories/")
# The commands whose first run of this version on a cube written before the ledger upgrades it.
UPGRADING_COMMANDS = {"append_ingest", "release_create", "stale_sweep"}
LAYOUT_PREFIXES = ("ledger/", "checkpoint/", "attempts/", "runs/ledger-upgrade/")
LAYOUT_RUN_FIELDS = ("attempt", "ledger_number")
_LEDGER_ENTRY = re.compile(r"ledger/\d{8}/\d{20}\.json")
_OLD_SEGMENT = re.compile(r".*/events-(\d{5})\.jsonl")
_NEW_SEGMENT = re.compile(r"(runs/.+)/events-(.+)-\d{5}\.jsonl")
TERMINAL = ("complete", "failed", "abandoned")
FENCE_RUN = "ledger-upgrade"
SCHEMA_PATH = ".firecube/schema.json"

# One preallocate run and one ingest run, by shape, as the cubes are written.
EXPECTED_RUNS = [
    ("direct_zarr_capable_test_plugin-host-__slot=0-100", "complete"),
    ("preallocate", "complete"),
]

_RUN_ID = re.compile(
    r"[\w]+-host-[0-9a-f]{32}__slot=\d+-\d+|preallocate:[0-9a-f]{16}"
    r"|release-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
)
_SHA256 = re.compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])")
_OTHER_HEX = re.compile(r"(?<![0-9a-f.])(?=[0-9]*[a-f])(?:[0-9a-f]{32}|[0-9a-f]{16})(?![0-9a-f])")
# An epoch-seconds float or an ISO time in a file's bytes: its textual length varies per build.
_RUNTIME_STAMP = re.compile(rb"\b\d{9,}\.\d+|\d{4}-\d\d-\d\dT\d\d:")
_ISO = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)?")


def _shape(run_id: str) -> str:
    """Return a run id without its random part."""
    shape = re.sub(r"^preallocate:.*$", "preallocate", run_id)
    shape = re.sub(r"^release-.*$", "release", shape)
    return re.sub(r"host-[0-9a-f]{32}", "host-", shape)


class _Normaliser:
    """Normalise one observation; see the module docstring for the rules."""

    def __init__(self, roots: dict[str, str], raw_text: str, historical: list[Any]) -> None:
        self.roots = roots
        self.hashes: dict[str, str] = {}
        ids = sorted(set(_RUN_ID.findall(raw_text)), key=lambda rid: (_shape(rid), rid))
        seen: dict[str, int] = {}
        self.runs: dict[str, str] = {}
        for rid in ids:
            seen[_shape(rid)] = seen.get(_shape(rid), 0) + 1
            self.runs[rid] = f"{_shape(rid)}#{seen[_shape(rid)]}"
        floats = sorted({v for v in historical if isinstance(v, float)})
        isos = sorted({v for v in historical if isinstance(v, str)})
        self.floats = {v: f"<F{rank}>" for rank, v in enumerate(floats, 1)}
        self.isos = {v: f"<I{rank}>" for rank, v in enumerate(isos, 1)}
        self.sort_lists = False

    def _hash(self, digest: str, assign: bool) -> str:
        if digest not in self.hashes and assign:
            self.hashes[digest] = f"sha#{len(self.hashes) + 1}"
        return self.hashes.get(digest, "sha#?")

    def text(self, text: str, assign: bool = True) -> str:
        for real, placeholder in self.roots.items():
            text = text.replace(real, placeholder)
        text = _RUN_ID.sub(lambda m: self.runs[m.group()], text)
        text = re.sub(r"blobs/sha256/[0-9a-f]{2}/", "blobs/sha256/<2>/", text)
        text = _SHA256.sub(lambda m: self._hash(m.group(), assign), text)
        text = _OTHER_HEX.sub("<HEX>", text)
        return _ISO.sub(lambda m: self.isos.get(m.group(), "<NEW>"), text)

    def value(self, value: Any, key: str | None = None, assign: bool = True) -> Any:
        if isinstance(value, float):
            return self.floats.get(value, "<NEW>")
        if isinstance(value, str):
            return value if key == "epoch" else self.text(value, assign)
        if isinstance(value, dict):
            order = sorted(value, key=lambda k: (self.text(str(k), False), str(k)))
            return {self.text(str(k), assign): self.value(value[k], str(k), assign) for k in order}
        if isinstance(value, list):
            if self.sort_lists and all(isinstance(item, dict) for item in value):
                value = sorted(
                    value, key=lambda item: json.dumps(self.value(item, key, False), sort_keys=True)
                )
            return [self.value(item, key, assign) for item in value]
        return value


def _walk(value: Any) -> list[Any]:
    """Return every float and ISO string held in a parsed JSON value."""
    if isinstance(value, float) or (isinstance(value, str) and _ISO.fullmatch(value)):
        return [value]
    children = (
        value.values() if isinstance(value, dict) else value if isinstance(value, list) else []
    )
    return [found for child in children for found in _walk(child)]


def _read_state(cube: Path) -> tuple[dict[str, Any], list[str], dict[str, list[str]]]:
    """Return the JSON documents, the file names and the event types per run of a cube."""
    control = cube / ".firecube"
    files = sorted(p.relative_to(control).as_posix() for p in control.rglob("*") if p.is_file())
    documents = {
        p.relative_to(control).as_posix(): json.loads(p.read_text())
        for p in sorted(control.rglob("*.json"))
    }
    events: dict[str, list[str]] = {}
    for path in sorted(control.rglob("events-*.jsonl")):
        for line in path.read_text().splitlines():
            events.setdefault(path.parent.name, []).append(json.loads(line)["event_type"])
    return documents, files, events


def _check_sizes(cube: Path, documents: dict[str, Any]) -> dict[str, Any]:
    """Check each size and digest of a manifest or inventory row against the bytes it describes.

    A manifest row describes the blob named by its digest; an inventory row describes the
    object at its key. A row that disagrees with those bytes is changed data and fails here.
    Returns a copy in which the size of a file that carries a run-time stamp is ``<SIZE>``,
    because that size differs from one cube build to the next; every other size stays.
    """
    blobs = cube / ".firecube" / "metadata" / "blobs" / "sha256"
    checked = deepcopy(documents)
    for name, document in checked.items():
        if name.startswith("metadata/manifests/"):
            rows = [
                (row, blobs / row["digest"][7:9] / row["digest"][7:])
                for row in document["documents"]
            ]
        elif name.startswith("releases/inventories/"):
            rows = [(row, cube / row["key"]) for row in document["objects"]]
        else:
            continue
        for row, location in rows:
            data = location.read_bytes()
            actual = (len(data), f"sha256:{hashlib.sha256(data).hexdigest()}")
            assert actual == (row["size"], row["digest"]), (
                f"{name}: row {row} does not match its bytes (size, digest) {actual}"
            )
            if _RUNTIME_STAMP.search(data):
                row["size"] = "<SIZE>"
    return checked


def _status(document: Any) -> Any:
    return document.get("status") if isinstance(document, dict) else None


def _require_layout(
    files: list[str], documents: dict[str, Any], before: dict[str, Any]
) -> set[str]:
    """Fail unless the observed cube holds the whole upgrade of layout ``ledger-v1``.

    This runs before any allowed difference is projected away, so a state that lacks a part of the
    upgrade is rejected instead of normalised into the recorded one. It returns the attempt values
    that the state itself records, which the segment names are matched against.
    """
    schema = documents["schema.json"]
    assert (schema["schema_version"], schema["layout"]) == ("v3", "ledger-v1"), schema
    entries = [d for n, d in documents.items() if _LEDGER_ENTRY.fullmatch(n)]
    assert entries, "the command wrote no ledger entry"
    fences = [e for e in entries if e.get("run_id") == FENCE_RUN]
    assert [e.get("kind") for e in fences] == ["maintenance"], "no single numbered fence run"
    ended = {
        n.split("/")[1]
        for n, d in before.items()
        if n.startswith("runs/") and n.endswith("/run.json") and _status(d) in TERMINAL
    }
    assert ended <= {e.get("run_id") for e in entries}, "an ended run of the cube is not numbered"
    assert "checkpoint/_hint.json" in files, "the upgrade wrote no checkpoint hint"
    assert any(n.startswith("checkpoint/manifests/") for n in files), "no checkpoint manifest"
    fresh = [n for n in documents if n.endswith("/run.json") and n.startswith("runs/")]
    fresh = [n for n in fresh if n not in before]
    assert f"runs/{FENCE_RUN}/run.json" in fresh, "the fence run left no run.json"
    assert all("attempt" in documents[n] for n in fresh), "a run of this version has no attempt"
    return {str(documents[n]["attempt"]) for n in fresh} | {
        str(e["attempt"]) for e in entries if "attempt" in e
    }


def _project_schema_rows(files: list[str], schema: bytes, *document_sets: dict[str, Any]) -> None:
    """Put back the rows that the release snapshot leaves out, so the recorded cell of a release still matches.

    A release snapshot and its inventory skip ``schema.json``. The recorded cells hold the document
    in the manifest, its blob, and two inventory rows. The state must hold none of them, and the
    projection adds them from the ``schema.json`` the cube held before the command.
    """
    digest = f"sha256:{hashlib.sha256(schema).hexdigest()}"
    blob = f"metadata/blobs/sha256/{digest[7:9]}/{digest[7:]}"
    manifests = [n for n in document_sets[0] if n.startswith("metadata/manifests/")]
    stamped = "<SIZE>" if _RUNTIME_STAMP.search(schema) else len(schema)
    held = {"digest": digest, "kind": "firecube_schema", "path": SCHEMA_PATH, "size": len(schema)}
    row_bytes = len(json.dumps(held, sort_keys=True, separators=(",", ":")))
    for documents in document_sets:
        size: int | str = len(schema) if documents is document_sets[0] else stamped
        for name in manifests:
            rows = documents[name]["documents"]
            assert all(r["path"] != SCHEMA_PATH for r in rows), "a snapshot holds schema.json"
            rows.append({"digest": digest, "kind": "firecube_schema", "path": SCHEMA_PATH} | {"size": size})  # fmt: skip
        for name, document in documents.items():
            if name.startswith("releases/inventories/"):
                keys = {r["key"] for r in document["objects"]}
                assert SCHEMA_PATH not in keys, "an inventory holds schema.json"
                for row in document["objects"]:
                    if row["key"].startswith(".firecube/metadata/manifests/"):
                        # The recorded manifest holds the schema row: one more compact JSON row.
                        row["size"] += 1 + row_bytes
                for key in (SCHEMA_PATH, f".firecube/{blob}"):
                    document["objects"].append({"digest": digest, "key": key, "size": size})
    if manifests:
        files.append(blob)


def _remove_ledger_layout(
    files: list[str],
    events: dict[str, list[str]],
    before: dict[str, Any],
    schema: bytes,
    *document_sets: dict[str, Any],
) -> None:
    """Remove exactly the differences of layout ``ledger-v1`` from an observed state.

    They are the files, documents and events under the layout prefixes and the fence run, the one
    row each of them has in every release inventory, the layout name in ``schema.json`` (restored
    to the document the cube held before), the run fields of the layout, the attempt in a segment
    name, and the schema rows that the release snapshot omits. ``_require_layout`` checks the state first.
    """
    attempts = _require_layout(files, document_sets[0], before)
    del events[FENCE_RUN]
    # A segment of an attempt is `events-<attempt>-<NNNNN>`; it continues the run's old numbering.
    renamed: dict[str, str] = {}
    by_run: dict[str, list[str]] = {}
    for name in sorted(files):
        found = _NEW_SEGMENT.fullmatch(name)
        if found and found.group(2) in attempts:
            by_run.setdefault(found.group(1), []).append(name)
    for run, names in by_run.items():
        old = [int(m.group(1)) for n in files if (m := _OLD_SEGMENT.fullmatch(n)) and n.startswith(run + "/")]  # fmt: skip
        for position, name in enumerate(names, max(old, default=-1) + 1):
            renamed[name] = f"{run}/events-{position:05d}.jsonl"
    files[:] = [renamed.get(n, n) for n in files if not n.startswith(LAYOUT_PREFIXES)]
    for documents in document_sets:
        documents["schema.json"] = before["schema.json"]
        for name in [n for n in documents if n.startswith(LAYOUT_PREFIXES)]:
            del documents[name]
        for name, document in documents.items():
            if name.startswith("runs/") and name.endswith("/run.json"):
                for field in LAYOUT_RUN_FIELDS:
                    document.pop(field, None)
            if name.startswith("releases/inventories/"):
                keep = [r for r in document["objects"] if not r["key"].removeprefix(".firecube/").startswith(LAYOUT_PREFIXES)]  # fmt: skip
                assert len(keep) < len(document["objects"]), f"{name} lacks the layout rows"
                document["objects"] = keep
    _project_schema_rows(files, schema, *document_sets)


def _stale_the_ingest_run(cube: Path) -> None:
    """Turn the ingest run of ``cube`` into a started run last heard from in 1970."""
    for run_json in (cube / ".firecube" / "runs").glob("*slot=*/run.json"):
        record = json.loads(run_json.read_text())
        record["status"] = "started"
        record["started_at"] = record["updated_at"] = 1.0
        record.pop("completed_at", None)
        run_json.write_text(json.dumps(record, separators=(",", ":"), sort_keys=True))


def _commands(cube: Path, tmp_path: Path) -> dict[str, list[str]]:
    """Map a command name to its argv against ``cube``."""
    target = ["--target", cube.as_uri()]
    return {
        "runs_list_json": ["chunks", "runs", "list", *target, "-f", "json"],
        "runs_list_table": ["chunks", "runs", "list", *target],
        "append_ingest": [
            *["ingest", PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"],
            *[*target, "--product-name", "p", "--slot-start", "100", "--slot-end", "200"],
            *[*STORAGE_FLAGS, "--write-mode", "direct"],
        ],
        "release_create": [
            *["release", "create", "1.0.0", *target, "--yes-i-really-mean-it"],
            *["--output", (tmp_path / "artifact").as_uri(), "-f", "json"],
        ],
        "stale_runs_list_json": ["chunks", "runs", "list", *target, "-f", "json"],
        "stale_sweep": [
            *["chunks", "runs", "abandon", *target, "--all-stale", "--reason", "sweep"],
            "--yes-i-really-mean-it",
        ],
    }


_RUNS_TABLE_WITH_SCOPE = re.compile(r"Run ID +Status +State +Parts +Events(?: +Skipped)? +Scope")


def _without_scope_column(table: str) -> str:
    """Take back what the Scope column of a runs table adds, so the recorded cells stay valid.

    That is the ` Scope` suffix of the header, six characters of the rule line and the
    ` <cell>` suffix of each row, padding untouched. Any other table is returned as it is.
    """
    header, *rows = table.splitlines()
    if not _RUNS_TABLE_WITH_SCOPE.fullmatch(header):
        return table
    rows = [r[:-6] if r.startswith("-") else r[: -len(r.rsplit(" ", 1)[1]) - 1] for r in rows]
    return "\n".join([header.removesuffix(" Scope"), *rows])


@pytest.mark.parametrize(
    "table",
    [
        "Run ID  Status  State  Parts  Events\n-------\nrun-base  complete  active  2  14",
        "Run ID  Status  State  Parts  Events  Skipped\n-------\nrun-base  complete  active  2  14  3",
        "Run ID Execution Scope\n----------------------\nrun-base all locations",
    ],
    ids=["unscoped", "unscoped_with_skipped", "unrelated_header_ending_in_scope"],
)
def test_scope_column_is_taken_back_only_from_a_scoped_runs_table(table: str) -> None:
    assert _without_scope_column(table) == table


def _observe(
    original: Path, command: str, tmp_path: Path, expect_upgrade: bool = False
) -> tuple[int, dict[str, Any], str]:
    """Run ``command`` on a copy of ``original``; return exit code, normalised state, stderr.

    With ``expect_upgrade`` the cube must hold no key of the layout before the command, and the
    state returned is the observed one without the keys the command created.
    """
    copy = tmp_path / "cube.zarr"
    shutil.copytree(original, copy)
    if command in STALE_COMMANDS:
        _stale_the_ingest_run(copy)
    before_documents, before_files, _ = _read_state(copy)
    before_schema = (copy / ".firecube" / "schema.json").read_bytes()
    if expect_upgrade:
        assert not [n for n in before_files if n.startswith(LAYOUT_PREFIXES)], "already upgraded"

    completed = run_cli(current_tree(), *_commands(copy, tmp_path)[command])

    documents, files, events = _read_state(copy)
    # The local driver leaves a permanent guard file beside a key it writes conditionally. The
    # recorded cells hold the one of `claims/`; the ones of the control root, of a run directory
    # and of `metadata/refs/` come from the conditional writes of this version, so a guard file
    # the cube did not hold before the command is no state. Any other new file stays compared.
    files = [
        n
        for n in files
        if n in before_files or n.rsplit("/", 1)[-1] != GUARD_FILE_NAME or n.startswith("claims/")
    ]
    checked = _check_sizes(copy, documents)
    if expect_upgrade:
        _remove_ledger_layout(files, events, before_documents, before_schema, documents, checked)
    roots = {
        copy.as_uri(): "<CUBE_URI>",
        copy.as_posix(): "<CUBE>",
        original.as_uri(): "<ORIGINAL_URI>",
        original.as_posix(): "<ORIGINAL>",
        tmp_path.as_uri(): "<TMP_URI>",
        tmp_path.as_posix(): "<TMP>",
    }
    raw = "\n".join([completed.stdout, *files, *(json.dumps(d) for d in documents.values())])
    norm = _Normaliser(roots, raw, _walk(before_documents))

    try:
        stdout: Any = json.loads(completed.stdout)
    except json.JSONDecodeError:
        stdout = completed.stdout
    if expect_upgrade and isinstance(stdout, dict) and "storage" in stdout.get("metrics", {}):
        # The pointer to the newest control-plane state is the checkpoint hint now; the recorded
        # cell named the compact cache's LATEST.json.
        storage = stdout["metrics"]["storage"]
        hint = f"{copy.as_uri()}/.firecube/checkpoint/_hint.json"
        assert storage["latest_pointer"] == hint, storage
        storage["latest_pointer"] = f"{copy.as_uri()}/.firecube/compact/LATEST.json"
    if isinstance(stdout, str) and stdout.startswith("Run ID"):
        header, *rows = _without_scope_column(stdout).splitlines()
        # The listing follows the directory order of the store, which is not part of the contract.
        stdout = "\n".join([norm.text(header), *sorted(norm.text(row) for row in rows)])
    elif isinstance(stdout, list):
        stdout = sorted(
            (norm.value(row, None, False) for row in stdout),
            key=lambda r: json.dumps(r, sort_keys=True),
        )
    else:
        stdout = norm.value(stdout)

    normalised_documents: dict[str, Any] = {}
    for name in sorted(documents, key=lambda n: (norm.text(n, False), n)):
        norm.sort_lists = name.startswith(CONTENT_ADDRESSED_PREFIXES)
        normalised_documents[norm.text(name)] = norm.value(checked[name])
    norm.sort_lists = False
    state = {
        "stdout": stdout,
        "files": sorted(norm.text(name, False) for name in files),
        "documents": normalised_documents,
        "event_types": {norm.text(run): types for run, types in sorted(events.items())},
    }
    return completed.returncode, state, completed.stderr[-2000:]


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _summary(value: Any) -> str:
    if isinstance(value, str):
        return f"text of {len(value.splitlines())} lines"
    if isinstance(value, list):
        return f"{len(value)} items"
    keys = ("status", "outcome", "events", "parts", "version", "kind")
    parts = [f"{k}={value[k]}" for k in keys if k in value]
    parts += [f"{k}={len(v)}" for k, v in sorted(value.items()) if isinstance(v, list)]
    return " ".join(parts) or f"{len(value)} keys"


def _entry(value: Any) -> dict[str, str]:
    return {"sha256": _digest(value), "summary": _summary(value)}


def _runs_of(events: list[str]) -> str:
    """Write an event type list with runs of one type collapsed."""
    out: list[str] = []
    for event in events:
        if out and out[-1].split("*")[0] == event:
            count = int(out[-1].partition("*")[2] or 1) + 1
            out[-1] = f"{event}*{count}"
        else:
            out.append(event)
    return ",".join(out)


def _golden_cell(exit_code: int, state: dict[str, Any]) -> dict[str, Any]:
    return {
        "exit_code": exit_code,
        "stdout": _entry(state["stdout"]),
        "files": {"count": len(state["files"]), "sha256": _digest(state["files"])},
        "documents": {name: _entry(doc) for name, doc in state["documents"].items()},
        "event_types": {run: _runs_of(types) for run, types in state["event_types"].items()},
    }


def _dump_golden(value: Any, depth: int = 0) -> str:
    """Write JSON one entry per line down to the documents, and each document on one line."""
    expand = depth < 3 or (
        depth == 3 and isinstance(value, dict) and all(isinstance(v, dict) for v in value.values())
    )
    if not expand or not isinstance(value, dict) or not value:
        return json.dumps(value, sort_keys=True)
    pad = "  " * (depth + 1)
    rows = [f"{pad}{json.dumps(k)}: {_dump_golden(v, depth + 1)}" for k, v in sorted(value.items())]
    return "{\n" + ",\n".join(rows) + "\n" + "  " * depth + "}"


def _mismatch(state: dict[str, Any], recorded: dict[str, Any]) -> str:
    """Print the normalised content of everything that differs from the recorded digests."""
    observed = _golden_cell(0, state)
    lines = []
    if observed["stdout"] != recorded["stdout"]:
        lines.append(f"stdout: {json.dumps(state['stdout'], sort_keys=True)}")
    if observed["files"] != recorded["files"]:
        lines.append(f"files: {json.dumps(state['files'])}")
    for name in sorted(state["documents"].keys() | recorded["documents"].keys()):
        if observed["documents"].get(name) != recorded["documents"].get(name):
            doc = json.dumps(state["documents"].get(name, "<absent>"), sort_keys=True)
            lines.append(f"{name}: {doc}\n  recorded {recorded['documents'].get(name)}")
    if observed["event_types"] != recorded["event_types"]:
        lines.append(f"event types: {observed['event_types']}")
    return "\n".join(lines)


@pytest.fixture(scope="module", params=sorted(CUBE_REFS))
def cube(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> tuple[str, Path]:
    """A small real cube written by the CLI of the parametrised tree: preallocate, one ingest."""
    kind: str = request.param
    tree = release_tree(CUBE_REFS[kind])
    path = tmp_path_factory.mktemp("cube") / "cube.zarr"
    target = ["--target", path.as_uri(), "--product-name", "p", *STORAGE_FLAGS]
    steps = [
        ["zarr", "preallocate", PLUGIN, *target, "--write-mode", "direct"],
        [
            *["ingest", PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"],
            *[*target, "--slot-start", "0", "--slot-end", "100", "--write-mode", "direct"],
        ],
    ]
    for argv in steps:
        written = run_cli(tree, *argv)
        assert written.returncode == 0, f"{kind} {argv[:2]}: {written.stderr}"
    return kind, path


@pytest.mark.skipif(bool(RECAPTURE), reason="capture run: comparisons are not run")
@pytest.mark.parametrize("command", COMMANDS)
def test_command_on_existing_cube_matches_recorded_output_and_state(
    cube: tuple[str, Path], command: str, tmp_path: Path
) -> None:
    """The tree under test treats a cube written by an older tree as it did at 36b4e660.

    The one stated exception is the layout that a first ingest, release or sweep creates.
    """
    kind, original = cube
    exit_code, state, stderr = _observe(original, command, tmp_path, command in UPGRADING_COMMANDS)

    golden = json.loads((GOLDEN_DIR / f"{kind}.json").read_text())
    recorded = golden["cells"][command]
    assert _golden_cell(exit_code, state) == recorded, (
        f"{_mismatch(state, recorded)}\n--- stderr ---\n{stderr}\n"
        f"recorded at {golden['provenance']}; the {kind} writer is now "
        f"{resolve_commit(CUBE_REFS[kind])}"
    )


@pytest.mark.skipif(not RECAPTURE, reason="set FIRECUBE_RECAPTURE_GOLDEN=<commit> to capture")
@pytest.mark.parametrize("command", COMMANDS)
def test_golden_capture_refuses_foreign_tree_and_failed_command(
    cube: tuple[str, Path], command: str, tmp_path: Path
) -> None:
    """Write the golden cell of one command, from a tree that is the claimed commit."""
    kind, original = cube
    captured_at = assert_tree_is_commit(current_tree(), RECAPTURE)
    exit_code, state, stderr = _observe(original, command, tmp_path)
    assert exit_code == 0, f"{kind} {command} exited {exit_code}; refusing to record it\n{stderr}"

    golden_path = GOLDEN_DIR / f"{kind}.json"
    golden = json.loads(golden_path.read_text()) if golden_path.exists() else {}
    provenance = {
        "captured_at": captured_at,
        "writer": {"ref": kind, "commit": resolve_commit(CUBE_REFS[kind])},
    }
    assert golden.get("provenance", provenance) == provenance, "golden holds another provenance"
    golden["provenance"] = provenance
    golden.setdefault("cells", {})[command] = _golden_cell(exit_code, state)
    golden_path.parent.mkdir(parents=True, exist_ok=True)
    golden_path.write_text(_dump_golden(golden) + "\n")


@pytest.mark.skipif(bool(RECAPTURE), reason="capture run: comparisons are not run")
def test_run_records_classify_as_they_do_today(cube: tuple[str, Path]) -> None:
    """Both cubes list one complete preallocate run and one complete ingest run, none stale."""
    _, path = cube
    completed = run_cli(
        current_tree(), "chunks", "runs", "list", "--target", path.as_uri(), "-f", "json"
    )

    assert completed.returncode == 0, completed.stderr
    listed = json.loads(completed.stdout)
    assert sorted((_shape(run["run_id"]), run["status"]) for run in listed) == EXPECTED_RUNS
    assert [run["stale"] for run in listed] == [False, False]
    stored = [
        json.loads(run_json.read_text())
        for run_json in (path / ".firecube" / "runs").glob("*/run.json")
    ]
    assert sorted((record["schema_version"], record["status"]) for record in stored) == [
        ("v2", "complete"),
        ("v2", "complete"),
    ]


@pytest.mark.skipif(bool(RECAPTURE), reason="capture run: comparisons are not run")
def test_runs_list_table_scope_cells_are_the_slot_ranges_and_groups_the_runs_record(
    cube: tuple[str, Path],
) -> None:
    _, path = cube
    completed = run_cli(current_tree(), "chunks", "runs", "list", "--target", path.as_uri())

    assert completed.returncode == 0, completed.stderr
    header, _rule, *rows = completed.stdout.splitlines()
    assert header.split()[-1] == "Scope", header
    stored = {}
    for run_json in (path / ".firecube" / "runs").glob("*/run.json"):
        record = json.loads(run_json.read_text())
        start, end = record["slot_range"] if record.get("slot_range") else (None, None)
        span = "" if start is None else f"[{start},{end})"
        group = record.get("slot_group")
        stored[record["run_id"]] = (
            f"{group}:{span}" if group is not None and span else group or span or "-"
        )
    assert {row.split()[0]: row.split()[-1] for row in rows} == stored
    assert any(cell != "-" for cell in stored.values()), stored
