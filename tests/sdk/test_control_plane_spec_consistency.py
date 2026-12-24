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

"""The control-plane spec page must not drift from the code it documents.

``docs/reference/control-plane-spec.md`` is a normative file-format
specification, so unlike the other reference pages it cannot be generated
from docstrings. These tests pin its highest-drift claims to their sources:
the layout paths to the control-plane path constants, the WAL event-type
table to the ``EVENT_*`` constants, the precedence table to the exhaustive
row enumeration in the precedence-matrix test docstring, and the version and
staleness literals to their defining constants. Adding an event type or
renaming a path without updating the spec fails here.

A second group of tests is a registration gate. ``RECORD_TYPES`` lists every key
pattern that the code writes under a product's ``.firecube/``, built from the
code's constants and key builders. The spec must register each one under the
heading the table names: the section states the type's version, and one entry
of it (a paragraph, list item or table row) names the pattern, a ``Writer:`` and a
``Remover:`` (``nothing`` when nothing removes it). A store that the code wrote
must hold no key outside the table.
"""

from __future__ import annotations

import json
import re
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple, cast

import pytest
from tests.helpers.storage import make_test_binding

from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane import _checkpoint as ck
from firecube.core.controlplane import _ledger as led
from firecube.core.controlplane import inventories as inv
from firecube.core.controlplane import metadata_snapshots as ms
from firecube.core.controlplane import releases as rel
from firecube.core.controlplane import types as cp_types
from firecube.core.controlplane.claims import DEFAULT_STALE_THRESHOLD_S
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.archive.incremental import ARCHIVE_RUN_PREFIX
from firecube.maintenance.zarr._journal import JOURNAL_SCHEMA_VERSION, _journal_path
from firecube.maintenance.zarr.rechunk.journal import COMPLETENESS_PREFIX, RECHUNK_RUN_PREFIX
from firecube.maintenance.zarr.upgrade.upgrade import UPGRADE_RUN_PREFIX

pytestmark = pytest.mark.docs_static

_REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC_PAGE = _REPO_ROOT / "docs" / "reference" / "control-plane-spec.md"
MATRIX_TEST = _REPO_ROOT / "tests" / "integration" / "test_resolved_index_precedence_matrix.py"


def _spec_text() -> str:
    return SPEC_PAGE.read_text(encoding="utf-8")


def test_layout_paths_match_constants_and_the_ledger_keys() -> None:
    spec = _spec_text()
    expected_paths = [
        cp_types.CONTROL_DIRNAME,
        cp_types.SCHEMA_FILENAME,
        "ledger/",
        "checkpoint/manifests/",
        "checkpoint/blocks/",
        "checkpoint/_hint.json",
        "attempts/",
        f"{cp_types.RUNS_DIRNAME}/",
        f"{cp_types.CLAIMS_DIRNAME}/",
        f"{cp_types.METADATA_DIRNAME}/",
        f"{cp_types.RELEASES_DIRNAME}/",
        f"{cp_types.INDEX_DIRNAME}/{cp_types.INDEX_CURRENT_FILENAME}",
        f"{cp_types.SLOT_INDEX_DIRNAME}/{cp_types.SLOT_INDEX_CURRENT_FILENAME}",
    ]
    missing = [path for path in expected_paths if path not in spec]
    assert not missing, (
        f"control-plane spec layout is missing paths defined in "
        f"firecube.core.controlplane.types: {missing}"
    )


def test_every_wal_event_type_is_documented() -> None:
    spec = _spec_text()
    event_types = {
        value
        for name, value in vars(cp_types).items()
        if name.startswith("EVENT_") and isinstance(value, str)
    }
    assert event_types, "no EVENT_* constants found; the source layout changed"
    missing = sorted(value for value in event_types if f"`{value}`" not in spec)
    assert not missing, (
        f"control-plane spec event-type table is missing WAL event types "
        f"defined in firecube.core.controlplane.types: {missing}"
    )


def test_schema_versions_and_stale_default_match_code() -> None:
    spec = _spec_text()
    assert f'`"{cp_types.LAYOUT_SCHEMA_VERSION}"`' in spec, (
        f'spec must state the layout version `"{cp_types.LAYOUT_SCHEMA_VERSION}"` of schema.json '
        f"from types.LAYOUT_SCHEMA_VERSION"
    )
    assert f'`"{cp_types.SCHEMA_VERSION}"`' in spec, (
        f"spec must state the version of the records "
        f'`"{cp_types.SCHEMA_VERSION}"` from types.SCHEMA_VERSION'
    )
    record_version = cp_types.ResolvedIndexRecord.__dataclass_fields__["schema_version"].default
    assert f'`"{record_version}"`' in spec, (
        f'spec must state the resolved-index record version `"{record_version}"`'
    )
    assert f"default {DEFAULT_STALE_THRESHOLD_S}" in spec, (
        f"spec must state the claim staleness default of {DEFAULT_STALE_THRESHOLD_S} seconds "
        f"from claims.DEFAULT_STALE_THRESHOLD_S"
    )


def test_precedence_table_matches_matrix_test_rows() -> None:
    """Each row the matrix test docstring enumerates appears in the spec table
    with a compatible outcome.

    The docstring of
    ``test_apply_resolved_index_precedence_never_raises_assertion_error``
    is the authoritative row-by-row contract. This test extracts its row
    numbers and outcome classes and requires the spec's precedence table to
    carry the same rows with matching outcome language.
    """

    docstring_rows: dict[int, str] = {}
    for line in MATRIX_TEST.read_text(encoding="utf-8").splitlines():
        match = re.search(r"row (\d)\s*[—-]+\s*(.+?)\.?$", line)
        if match:
            docstring_rows[int(match.group(1))] = match.group(2)
    assert set(docstring_rows) == set(range(1, 8)), (
        f"expected rows 1-7 in the matrix test docstring, found {sorted(docstring_rows)}; "
        f"realign the spec's precedence table with the docstring"
    )

    spec_rows: dict[int, str] = {}
    for line in _spec_text().splitlines():
        match = re.match(r"\|\s*(\d)\s*\|(.+)", line)
        if match:
            spec_rows[int(match.group(1))] = match.group(2).lower()
    assert set(spec_rows) == set(range(1, 8)), (
        f"spec precedence table must have exactly rows 1-7, found {sorted(spec_rows)}"
    )

    for row, contract in docstring_rows.items():
        spec_row = spec_rows[row]
        if "ResolvedIndexConflictError" in contract:
            expected = "conflict"
        elif "ManifestError" in contract:
            expected = "manifest error"
        elif "matched_existing" in contract:
            expected = "matched_existing"
        else:
            expected = "created"
        assert expected in spec_row, (
            f"spec precedence row {row} must state outcome {expected!r} to match the "
            f"matrix test docstring ({contract!r}), got: {spec_row!r}"
        )


class RecordType(NamedTuple):
    """One key pattern under `.firecube/`.

    ``pattern`` is the spelling of the spec's Layout block, ``key`` matches a stored key
    relative to `.firecube/`, ``heading`` is the spec heading that registers the type,
    ``version`` is the ``schema_version`` it carries (``None`` for none), ``term`` is how
    the opening paragraph of the spec lists a JSON document without ``schema_version``.
    """

    pattern: str
    key: str
    heading: str
    version: str | None
    term: str | None = None


_e, _H = re.escape, "[0-9a-f]"
_C, _RUNS, _PLAN = cp_types.CONTROL_DIRNAME, cp_types.RUNS_DIRNAME, cp_types.RUN_JOURNAL_FILENAME
_CK, _MD, _RL = cp_types.CHECKPOINT_DIRNAME, cp_types.METADATA_DIRNAME, cp_types.RELEASES_DIRNAME
_ROOT, _AT = StorageUri.from_local_path("/control"), "f" * 32
_SCHEMA, _LABEL = cp_types.SCHEMA_FILENAME, cp_types.PRODUCT_LABEL_FILENAME
_CURRENT = rel.CURRENT_REF_KEY.removeprefix(f"{_C}/")
_RUN_ID = f"{_RUNS}/<run_id>/{_PLAN}"
_META, _REFS = f"{_MD}/{ms.REFS_DIRNAME}/{ms.LATEST_REF_FILENAME}", f"{_MD}/{ms.BLOBS_DIRNAME}"
_RELDIR, _INDEX = _ROOT.join(_RL), f"{cp_types.INDEX_DIRNAME}/{cp_types.INDEX_CURRENT_FILENAME}"
_HINT = f"{_CK}/{cp_types.CHECKPOINT_HINT_FILENAME}"
_DOMAIN = cp_types.WriteDomain(product="p", category="zarr_append", name="g")
_SEGMENT: Any = SimpleNamespace(_attempt=_AT)
_JOURNAL_V, _INDEX_V = JOURNAL_SCHEMA_VERSION, cp_types.ResolvedIndexRecord.__dataclass_fields__["schema_version"].default  # fmt: skip


def _rel(uri: StorageUri, base: StorageUri = _ROOT) -> str:
    return uri.path.removeprefix(base.path).lstrip("/")


def _plan(prefix: str, pattern: str, heading: str, version: str | None, term: str | None = None):
    key = rf"{_RUNS}/{_e(prefix)}[^/]+/{_e(_PLAN)}"
    return RecordType(pattern, key, heading, version, term)


# fmt: off
RECORD_TYPES = (
    RecordType(_SCHEMA, _e(_SCHEMA), f"`{_SCHEMA}`", cp_types.LAYOUT_SCHEMA_VERSION),
    RecordType(_LABEL, _e(_LABEL), "Layout", None, f"`{_LABEL}`"),
    RecordType(GUARD_FILE_NAME, rf"(.*/)?{_e(GUARD_FILE_NAME)}", "Layout", None),
    RecordType(f"{cp_types.LEDGER_DIRNAME}/<shard>/<number>.json", rf"{cp_types.LEDGER_DIRNAME}/\d{{8}}/\d{{20}}\.json",
               "Entry: `ledger/<shard>/<number>.json`", None, "ledger entry"),
    RecordType(_HINT, _e(_HINT), "Hint: `checkpoint/_hint.json`", None, "checkpoint hint"),
    RecordType(f"{_CK}/manifests/<shard>/<number>.json", rf"{_CK}/manifests/\d{{8}}/\d{{20}}\.json",
               "Manifest: `checkpoint/manifests/<shard>/<N>.json`", None, "checkpoint manifest"),
    RecordType(f"{_CK}/blocks/<family>/<block>/<version>-<digest>.json.gz", rf"{_CK}/blocks/[^/]+/[^/]+/\d{{20}}-{_H}{{12}}\.json\.gz",
               "Blocks: `checkpoint/blocks/<family>/<block>/<version>-<digest>.json.gz`", None, "checkpoint block"),
    RecordType(f"{cp_types.ATTEMPTS_DIRNAME}/<run>~<attempt>.json", rf"{cp_types.ATTEMPTS_DIRNAME}/[^/]+~{_H}{{32}}\.json",
               "Marker: `attempts/<run>~<attempt>.json`", None, "attempt marker"),
    RecordType(f"{_RUNS}/<run_id>/run.json", rf"{_RUNS}/[^/]+/run\.json", "Run Records", cp_types.SCHEMA_VERSION),
    RecordType(f"{_RUNS}/<run_id>/events-<attempt>-NNNNN.jsonl", rf"{_RUNS}/[^/]+/events-{_H}{{32}}-\d{{5}}\.jsonl",
               "WAL events", cp_types.RUN_EVENT_SCHEMA_VERSION),
    RecordType(f"{_RUNS}/<run_id>/events-<attempt>-abandon.jsonl", rf"{_RUNS}/[^/]+/events-{_H}{{32}}-abandon\.jsonl",
               "WAL events", cp_types.RUN_EVENT_SCHEMA_VERSION),
    RecordType(f"{_RUNS}/<run_id>/events-NNNNN.jsonl", rf"{_RUNS}/[^/]+/events-\d{{5}}\.jsonl",
               "WAL events", cp_types.RUN_EVENT_SCHEMA_VERSION),
    _plan(cp_types.METADATA_REVISION_RUN_PREFIX, _RUN_ID, "Zarr metadata revision journal: `runs/<run_id>/plan.json`", _JOURNAL_V),
    _plan(cp_types.SNAPSHOT_RESTORE_RUN_PREFIX, _RUN_ID, "Snapshot restore journal: `runs/<run_id>/plan.json`", cp_types.RUN_JOURNAL_SCHEMA_VERSION),
    _plan(ARCHIVE_RUN_PREFIX, _RUN_ID, "Archive create journal: `runs/<run_id>/plan.json`", None, "archive create journal"),
    _plan(UPGRADE_RUN_PREFIX, f"{_RUNS}/{UPGRADE_RUN_PREFIX}<id>/{_PLAN}", "Upgrade plan journal: `runs/upgrade-<id>/plan.json`", _JOURNAL_V),
    _plan(RECHUNK_RUN_PREFIX, f"{_RUNS}/{RECHUNK_RUN_PREFIX}<uuid>/{_PLAN}", "Rechunk plan journal: `runs/rechunk-<uuid>/plan.json`", _JOURNAL_V),
    _plan(COMPLETENESS_PREFIX, f"{_RUNS}/{COMPLETENESS_PREFIX}<uuid>/{_PLAN}", "Rechunk completeness record: `runs/rechunked-<uuid>/plan.json`", _JOURNAL_V),
    RecordType(f"{cp_types.CLAIMS_DIRNAME}/<digest>.json", rf"{cp_types.CLAIMS_DIRNAME}/{_H}{{64}}\.json", "Claims", None, "claim"),
    RecordType(_INDEX, _e(_INDEX), "Resolved Index: `index/current.json`", _INDEX_V),
    RecordType(f"{_REFS}/{cp_types.BLOB_ALGORITHM}/<aa>/<hex>", rf"{_REFS}/{cp_types.BLOB_ALGORITHM}/{_H}{{2}}/{_H}{{64}}",
               "Metadata snapshots: `metadata/`", None),
    RecordType(f"{_MD}/{ms.MANIFESTS_DIRNAME}/<hash>.json", rf"{_MD}/{ms.MANIFESTS_DIRNAME}/{_H}{{64}}\.json",
               "Metadata snapshots: `metadata/`", ms.SNAPSHOT_SCHEMA_VERSION),
    RecordType(f"{_MD}/{ms.RECORDS_DIRNAME}/<hash>.json", rf"{_MD}/{ms.RECORDS_DIRNAME}/{_H}{{64}}\.json",
               "Metadata snapshots: `metadata/`", ms.SNAPSHOT_SCHEMA_VERSION),
    RecordType(_META, _e(_META), "Metadata snapshots: `metadata/`", ms.SNAPSHOT_SCHEMA_VERSION),
    RecordType(f"{_RL}/<key>.json", rf"{_RL}/[^/]+\.json", "Releases: `releases/`", rel.RELEASE_SCHEMA_VERSION),
    RecordType(_CURRENT, _e(_CURRENT), "Releases: `releases/`", rel.RELEASE_SCHEMA_VERSION),
    RecordType(f"{_RL}/{cp_types.INVENTORIES_DIRNAME}/<hash>.json", rf"{_RL}/{cp_types.INVENTORIES_DIRNAME}/{_H}{{64}}\.json",
               "Inventories: `releases/inventories/`", inv.INVENTORY_SCHEMA_VERSION),
)
# The keys that the code's own builders return, listed apart from the table so that a row
# that is dropped from it leaves its key unmatched.
_MD_ROOT = _ROOT.join(_MD)
BUILDER_KEYS = (
    _rel(led.entry_uri(_ROOT, 5)), _rel(ck.hint_uri(_ROOT)), ck.manifest_key(12),
    ck.block_key(("g", "00000001"), 5, "a" * 64), f"{cp_types.ATTEMPTS_DIRNAME}/{led.marker_name('r', _AT)}",
    f"{_RUNS}/r/{led.LedgerRunWriter._segment_name(_SEGMENT, 0)}",
    f"{_RUNS}/r/{RunEventWriter._segment_name(cast(Any, None), 0)}",
    f"{cp_types.CLAIMS_DIRNAME}/{_DOMAIN.claim_name}", _rel(ms._blob_uri(_MD_ROOT, "ab" + "c" * 62)),
    _rel(ms._manifest_uri(_MD_ROOT, "d" * 64)), _rel(ms._record_uri(_MD_ROOT, "d" * 64)),
    rel.record_key("1.0").removeprefix(f"{_C}/"), _rel(inv._inventory_uri(_RELDIR, "e" * 64)),
    *(_journal_path(f"{p}x").removeprefix(f"{_C}/") for p in (
        cp_types.METADATA_REVISION_RUN_PREFIX, cp_types.SNAPSHOT_RESTORE_RUN_PREFIX, ARCHIVE_RUN_PREFIX,
        UPGRADE_RUN_PREFIX, RECHUNK_RUN_PREFIX, COMPLETENESS_PREFIX)),
)
# fmt: on

_VERSION_TOKEN = re.compile(r"(?<![\w.])v\d+(?!\w|\.\d)")
_FIELD = re.compile(r"\b(Writer|Remover):\s*(.*?)(?=\b(?:Version|Writer|Remover):|$)")
_UNSAID = ("not specified", "unspecified", "unknown", "tbd", "n/a")


def _section(heading: str) -> list[str]:
    """The lines under ``heading``, up to the next heading of the same or a higher level."""
    lines = _spec_text().splitlines()
    in_fence, start, level = False, None, 0
    for number, line in enumerate(lines):
        in_fence ^= line.startswith("```")
        match = None if in_fence else re.match(r"(#{1,6}) (.+?)\s*$", line)
        if not match:
            continue
        if start is not None and len(match[1]) <= level:
            return lines[start:number]
        if start is None and match[2] == heading:
            start, level = number + 1, len(match[1])
    return lines[start:] if start is not None else []


def _entries(section: list[str]) -> list[str]:
    """Split a section into entries (paragraphs, list items, table rows), each unwrapped."""
    entries: list[list[str]] = [[]]
    for line in section:
        if not line.strip() or re.match(r"\s*(?:[-*|]|\d+\.)", line):
            entries.append([])
        entries[-1].append(line.strip())
    return [" ".join(" ".join(entry).split()) for entry in entries]


def _owner_problem(entry: str) -> str | None:
    """Say which of a named writer and a named remover the entry lacks."""
    fields = {label: value.strip(" .;,`") for label, value in _FIELD.findall(entry)}
    for label in ("Writer", "Remover"):
        value = fields.get(label, "")
        if not re.search(r"[A-Za-z]{2}", value) or value.lower().startswith(_UNSAID):
            return f"no named {label}"
    return "no named Writer" if fields["Writer"].lower().split()[0] in {"nothing", "none"} else None


def test_every_record_type_is_registered_in_the_spec(subtests: Any) -> None:
    spec = _spec_text()
    opening = " ".join(spec.split("\n## ", 1)[0].lower().split())
    for record in RECORD_TYPES:
        with subtests.test(msg=f"{record.pattern} under {record.heading}"):
            assert record.pattern in spec, f"the spec never names {record.pattern!r}"
            assert record.term is None or record.term in opening, (
                f"the opening paragraph must list {record.term!r} among the documents "
                f"that carry no schema_version"
            )
            section = _section(record.heading)
            assert section, f"the spec has no section headed {record.heading!r}"
            tokens = set(_VERSION_TOKEN.findall(" ".join(section)))
            assert record.version is None or record.version in tokens, (
                f"section {record.heading!r} must state version {record.version!r}, "
                f"it states {sorted(tokens)}"
            )
            entries = [entry for entry in _entries(section) if record.pattern in entry]
            problems = [_owner_problem(entry) for entry in entries]
            assert None in problems, (
                f"section {record.heading!r}: {problems[0] if problems else 'no entry'} "
                f"for {record.pattern!r}; an entry needs 'Writer: <name>' and "
                f"'Remover: <name, or nothing>'"
            )


def test_every_spec_layout_entry_is_a_known_record_type() -> None:
    block = re.search(r"^## Layout$.*?```text\n(.*?)```", _spec_text(), re.DOTALL | re.MULTILINE)
    assert block, "the spec has no Layout block"
    known = {record.pattern for record in RECORD_TYPES}
    unknown = [
        line.split()[0]
        for line in block[1].splitlines()[1:]
        if line.strip() and line.split()[0] not in known and "legacy" not in line.lower()
    ]
    assert not unknown, (
        f"Layout entries that name no record type of the table and are not marked legacy: {unknown}"
    )


def test_a_written_store_holds_only_registered_record_types(tmp_path: Path) -> None:
    product = "p"
    (tmp_path / "workspace").mkdir()
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=product), workspace=tmp_path / "workspace"
    )
    first, last = "2024-01-01T00:00:00", "2024-01-05T00:00:00"
    with closing(manager):
        for run_id, terminal in (("committed", "complete"), ("abandoned-by-id", None)):
            manager.record_run_started(
                product=product, run_id=run_id, output_path=str(tmp_path / product),
                output_format="zarr", size=0, meta={"plugin": "t"},
            )  # fmt: skip
            manager.record_span(
                product=product, run_id=run_id, batch_id="b1", group="g", status="active",
                coverage=SpanCoverage(
                    group="g", arrays=["g/v"], time_index_ranges=[[0, 4]],
                    time_min=first, time_max=last,
                ),
                meta={"plugin": "t", "group": "g", "time_min": first, "time_max": last},
            )  # fmt: skip
            if terminal:
                manager.record_run_terminal(
                    product=product, run_id=run_id, output_path=str(tmp_path / product),
                    output_format="zarr", size=1, meta={"plugin": "t"}, status=terminal,
                )  # fmt: skip
        manager.abandon_run(product=product, run_id="abandoned-by-id", reason="operator")
        for marker in tmp_path.rglob("attempts/abandoned-by-id~*.json"):
            marker.write_text(
                json.dumps(json.loads(marker.read_text()) | {"hb": time.time() - 3600})
            )
        manager.abandon_stale_runs(product=product, reason="sweep", dry_run=False)
        plan = manager.create_deletion_plan(
            product=product, chunk_type="span", filter_fn=lambda chunk: True
        )
        manager.execute_deletion(plan, delete_storage=False, delete_manifest=True)
        with manager.acquire_claim(
            product=product,
            domain=cp_types.exclusive_maintenance_domain(product),
            owner_id="snapshot-run",
        ):
            manager.take_snapshot(
                product, run_id="snapshot-run", trigger="registration",
                consistency="coherent", inventory=True,
            )  # fmt: skip

    control = tmp_path / product / cp_types.CONTROL_DIRNAME
    keys = [path.relative_to(control).as_posix() for path in control.rglob("*") if path.is_file()]
    assert any(key.endswith("-abandon.jsonl") for key in keys), "the store holds no abandon segment"
    assert any(key.endswith(GUARD_FILE_NAME) for key in keys), "no guard file was left"
    # The store never writes some types: the code's own key builders cover those.
    unregistered = [
        key
        for key in [*keys, *BUILDER_KEYS]
        if not any(re.fullmatch(r.key, key) for r in RECORD_TYPES)
    ]
    assert not unregistered, f"keys of the code that match no record type: {unregistered}"


def test_the_spec_states_the_checkpoint_summary_version() -> None:
    row = next(line for line in _spec_text().splitlines() if line.startswith("| `summary` |"))
    assert re.findall(r"`(\d+)`", row) == [str(ck.SUMMARY_VERSION)], (
        f"the manifest row of the spec must state summary {ck.SUMMARY_VERSION} "
        f"(checkpoint SUMMARY_VERSION), got: {row!r}"
    )
