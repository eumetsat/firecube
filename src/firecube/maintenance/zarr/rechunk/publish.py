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

"""Finish a journaled rechunk: copy, publish the documents, verify, record completeness."""

from __future__ import annotations

import posixpath
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.controlplane.types import canonical_json_bytes, exclusive_maintenance_domain
from firecube.core.errors import Message
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.layout import ResolvedArrayLayout, ResolvedLayout, unit_grid
from firecube.core.zarr.metadata_documents import ABSENT, metadata_document_digest
from firecube.maintenance.zarr._journal import JOURNAL_SCHEMA_VERSION, _journal_path
from firecube.maintenance.zarr.rechunk.copy import _copy_payload
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError, RechunkVerificationError
from firecube.maintenance.zarr.rechunk.guarantee import _check_guarantee, _take_snapshot
from firecube.maintenance.zarr.rechunk.journal import (
    _AFTER_TRIGGER,
    _COMPLETE_KIND,
    _completeness_id,
    _find_record,
    _live_documents,
)
from firecube.maintenance.zarr.rechunk.plan import _expected_layout
from firecube.maintenance.zarr.rechunk.source import _is_control

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.rechunk.guarantee import _Guarantee
    from firecube.maintenance.zarr.rechunk.journal import _Journal
    from firecube.maintenance.zarr.rechunk.plan import _Planned
    from firecube.maintenance.zarr.rechunk.workers import _Guard


def _planned_live(target: Product, journal: _Journal) -> dict[str, str]:
    """Return the digest of each planned document the target holds, read by name."""
    fs = target.session.fs()
    root = target.identity.product_uri
    found: dict[str, str] = {}
    for item in journal.documents:
        try:
            raw = fs.read_bytes(root.join(item.path))
        except FileNotFoundError:
            continue
        found[item.path] = metadata_document_digest(raw)
    return found


def _carry_index_record(
    source: Product,
    target: Product,
    guard: _Guard,
    journal: _Journal,
    report: Callable[[str], None],
) -> None:
    """Copy the source's resolved-index record verbatim into the target, if the source has one.

    The record describes the time index, not the chunk layout. The write is create-only,
    so a resumed run leaves a record already copied unchanged.
    """
    record = source.manager.find_index_record(product=source.label)
    if record is None:
        return
    guard.check()
    outcome = target.manager.import_index_record(
        product=target.label, record=record, run_id=journal.run_id
    )
    report(
        "copied the resolved-index record"
        if outcome == "created"
        else "the resolved-index record is already in place"
    )


def _apply(
    source: Product,
    target: Product,
    *,
    guard: _Guard,
    journal: _Journal,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
) -> tuple[str, str]:
    """Run the phases the target still needs; return the after snapshot and the record path."""
    from firecube.maintenance.zarr.metadata import open_metadata_target

    manager, label = target.manager, target.label
    record_id = _completeness_id(journal.run_id)
    found = _find_record(manager, label, journal.layout_digest)
    if found is not None:
        existing_id, existing = found
        if existing["documents"] != _live_documents(manager, label):
            raise RechunkVerificationError(
                Message(
                    "The documents of {target} changed after run {run_id} verified them.",
                    target=target.identity.product_uri.to_str(),
                    run_id=str(existing.get("run_id")),
                ),
                details=(),
            )
        report("the completeness record exists; recording the run complete")
        return str(existing["after_snapshot"]), _journal_path(existing_id)

    planned_paths = {item.path: item.digest for item in journal.documents}
    # A walk from the root misses the documents below a group whose document is absent,
    # so every planned document is read by name as well.
    live = {**_live_documents(manager, label), **_planned_live(target, journal)}
    third = sorted(
        path for path, digest in live.items() if planned_paths.get(path) not in (None, digest)
    ) + sorted(path for path in live if path not in planned_paths)
    if third:
        raise RechunkRefusedError(
            Message(
                "Rechunk run {run_id} stopped part way, and {listed} now hold bytes it did not "
                "plan; remove the output and run the rechunk again.",
                run_id=journal.run_id,
                listed=", ".join(third),
            ),
            paths=tuple(third),
        )
    metadata = open_metadata_target(session=target.session, manager=manager)
    if not live:
        _copy_payload(
            source, target, metadata.store, guard, journal, guarantee, planned, scratch_uri, report
        )
    else:
        report(f"{len(live)} of {len(journal.documents)} documents exist; the payload is complete")
    _remove_payload_temporaries(target, planned.layout, planned_paths, guard, report)
    written = _publish(metadata, journal, live, guard)
    report(f"wrote {written} of {len(journal.documents)} documents, the root last")
    _carry_index_record(source, target, guard, journal, report)

    details = _verify(source, target, planned, report)
    guard.check()
    moved = _check_guarantee(source, guarantee)
    details += moved
    if details:
        listed = "; ".join(details[:5])
        more = "" if len(details) <= 5 else f" ({len(details) - 5} more)"
        refresh = (
            Message(
                " Run {take} for the source as it is, then rechunk again.",
                take=_take_snapshot(source.identity.product_uri.to_str()),
            )
            if moved
            else ""
        )
        raise RechunkVerificationError(
            Message(
                "Rechunk run {run_id} found the output unequal to its source or the source "
                "unequal to its pin, and wrote no completeness record. {listed}{more}{refresh}",
                run_id=journal.run_id,
                listed=listed,
                more=more,
                refresh=refresh,
            ),
            details=tuple(details),
        )
    report(f"verified: the source matches {guarantee.pin}")
    verified = _live_documents(manager, label)
    if verified != planned_paths:
        raise RechunkVerificationError(
            Message(
                "The documents of {target} changed during the verification of run {run_id}.",
                target=target.identity.product_uri.to_str(),
                run_id=journal.run_id,
            ),
            details=(),
        )
    guard.check()
    after = manager.take_snapshot(
        label, run_id=journal.run_id, trigger=_AFTER_TRIGGER, consistency="coherent"
    )
    report(f"after snapshot {after.snapshot_id}")
    record = {
        "schema_version": JOURNAL_SCHEMA_VERSION,
        "kind": _COMPLETE_KIND,
        "record_id": record_id,
        "run_id": journal.run_id,
        "layout_digest": journal.layout_digest,
        "source": {
            "uri": journal.source_uri,
            "label": journal.source_label,
            "release": journal.release,
            "snapshot": journal.snapshot,
            "guarantee": journal.guarantee,
        },
        "after_snapshot": after.snapshot_id,
        "documents": verified,
    }
    if planned.zarr_format != 3:
        # Marks a v2 export; a record without the field is a v3 copy's.
        record["zarr_format"] = planned.zarr_format
    guard.check()
    manager.write_run_journal(label, record_id, canonical_json_bytes(record))
    report(f"completeness record {_journal_path(record_id)}")
    return after.snapshot_id, _journal_path(record_id)


_LOCAL_TEMPORARY: Final = re.compile(r"(?P<stem>.+)\.[0-9a-f]{32}\.partial")
"""The name zarr's LocalStore writes a key under before its rename: key stem, uuid4 hex, ``.partial``."""


def _unit_key(layout: ResolvedArrayLayout, coords: Sequence[int]) -> str:
    """Return the key, below the array, of the unit at *coords* in the array's chunk key encoding."""
    separator = layout.chunk_key_encoding.separator
    # The v3 chunk key encodings: "default" prefixes "c"; "v2" names a scalar "0".
    if layout.chunk_key_encoding.name == "default":
        return separator.join(["c", *map(str, coords)])
    return separator.join(map(str, coords)) or "0"


def _unit_coords(layout: ResolvedArrayLayout, stem: str) -> list[list[int]]:
    """Return the in-grid unit coordinates the digits of *stem* can name, the last one optional."""
    tokens = re.split(r"[./]", stem)
    if layout.chunk_key_encoding.name == "default":
        if tokens[0] != "c":
            return []
        tokens = tokens[1:]
    grid = unit_grid(layout.shape, layout.unit)
    if not grid:
        return [[]]
    if not all(token.isdigit() for token in tokens):
        return []
    coords = [int(token) for token in tokens]
    candidates = [coords] if len(coords) == len(grid) else []
    if len(coords) == len(grid) - 1:
        candidates.append([*coords, 0])
    return [
        candidate
        for candidate in candidates
        if all(0 <= coord < extent for coord, extent in zip(candidate, grid, strict=True))
    ]


def _is_unit_temporary(layout: ResolvedArrayLayout, relative: str) -> bool:
    """Whether *relative*, a path below the array, is the LocalStore temporary of one of its units.

    The temporary of key ``k`` is ``Path(k).with_suffix(".<hex>.partial")``, so its stem
    must round-trip through the array's own chunk key encoding.
    """
    from pathlib import PurePosixPath

    match = _LOCAL_TEMPORARY.fullmatch(posixpath.basename(relative))
    if match is None:
        return False
    stem = posixpath.join(posixpath.dirname(relative), match["stem"])
    # A "." separator puts the last coordinate in the suffix that the temporary replaces.
    return any(
        str(PurePosixPath(_unit_key(layout, candidate)).with_suffix("")) == stem
        for candidate in _unit_coords(layout, stem)
    )


def _is_unit(layout: ResolvedArrayLayout, relative: str) -> bool:
    """Whether *relative*, a path below the array, is the key of one of its units."""
    return any(
        _unit_key(layout, candidate) == relative for candidate in _unit_coords(layout, relative)
    )


def _remove_payload_temporaries(
    target: Product,
    layout: ResolvedLayout,
    documents: Iterable[str],
    guard: _Guard,
    report: Callable[[str], None],
) -> None:
    """Delete the write temporaries an interruption left in a local target for planned keys.

    The run removes each LocalStore temporary and each driver staging file of a planned
    unit or document by its literal name, under the held claims. A second listing then
    refuses any such file left outside the control plane.

    Raises:
        RechunkVerificationError: A file named like a write temporary remains.
    """
    from pathlib import PurePosixPath

    from firecube.core.filesystem.protocol import StagedUpload, StagedUploads

    root = target.identity.product_uri
    if root.protocol != "file":
        return
    session = target.session
    prefix = root.path.rstrip("/") + "/"
    arrays = sorted(layout.arrays, key=lambda array: -len(array.path))
    planned_documents = frozenset(documents)
    # LocalStore names the temporary of document ``d`` after ``Path(d).with_suffix("")``.
    document_stems = frozenset(
        str(PurePosixPath(path).with_suffix("")) for path in planned_documents
    )
    fs = session.fs()
    staging = cast(StagedUploads, fs) if StagedUploads in fs.capabilities() else None

    def temporaries() -> list[tuple[StorageUri, str]]:
        found = []
        for uri in session.find(root):
            relative = uri.path.removeprefix(prefix)
            if not _is_control(relative) and _LOCAL_TEMPORARY.fullmatch(
                posixpath.basename(relative)
            ):
                found.append((uri, relative))
        return found

    def staged() -> list[tuple[StagedUpload, str]]:
        if staging is None:
            return []
        return [
            (upload, upload.uri.path.removeprefix(prefix))
            for upload in staging.staged_uploads(root)
            if not _is_control(upload.uri.path.removeprefix(prefix))
        ]

    def owned(relative: str, test: Callable[[ResolvedArrayLayout, str], bool]) -> bool:
        for array in arrays:
            below = f"{array.path}/" if array.path else ""
            if relative.startswith(below):
                return test(array, relative.removeprefix(below))
        return False

    def owned_temporary(relative: str) -> bool:
        match = _LOCAL_TEMPORARY.fullmatch(posixpath.basename(relative))
        assert match is not None
        stem = posixpath.join(posixpath.dirname(relative), match["stem"])
        return stem in document_stems or owned(relative, _is_unit_temporary)

    def owned_staged(upload: StagedUpload) -> bool:
        key = upload.key.path.removeprefix(prefix)
        return key in planned_documents or owned(key, _is_unit)

    removed = 0
    for uri, relative in temporaries():
        if owned_temporary(relative):
            guard.check()
            session.delete_literal(uri)
            removed += 1
    for upload, _ in staged():
        if staging is not None and owned_staged(upload):
            guard.check()
            staging.remove_staged_upload(upload)
            removed += 1
    if removed:
        report(f"removed {removed} write temporaries an interrupted write left")
    left = sorted([relative for _, relative in temporaries()] + [r for _, r in staged()])
    if left:
        raise RechunkVerificationError(
            Message(
                "The output {target} holds files named like Zarr write temporaries that no "
                "planned unit or document owns, first {path}; remove the output and run the "
                "rechunk again.",
                target=root.to_str(),
                path=left[0],
            ),
            details=tuple(left),
        )


def _publish(metadata: Any, journal: _Journal, live: Mapping[str, str], guard: _Guard) -> int:
    """Create each planned document that is absent, in the journal's order, the root last."""
    from firecube.core.zarr.guard import metadata_authority

    written = 0
    held = metadata_authority.HeldClaim(
        domain_id=exclusive_maintenance_domain(metadata.product).identifier,
        owner_id=journal.run_id,
    )
    with metadata_authority.adopt_held_claim(metadata.scope, held) as authority:
        for item in journal.documents:
            if live.get(item.path) == item.digest:
                continue
            assert item.data is not None
            guard.check()
            try:
                metadata_authority.publish_raw(
                    authority, metadata.store, item.path, item.data, expect=ABSENT
                )
            except metadata_authority.DocumentPreconditionError as exc:
                raise RechunkRefusedError(
                    Message(
                        "A planned document changed during rechunk run {run_id}: {document} "
                        "holds bytes the run did not plan.",
                        run_id=journal.run_id,
                        document=item.path,
                    ),
                    paths=(item.path,),
                ) from exc
            written += 1
    return written


def _verify(
    source: Product, target: Product, planned: _Planned, report: Callable[[str], None]
) -> list[str]:
    """Compare the stored target with the source; return one sentence per failing difference.

    The source is the first store and the target the second, which must equal the plan.
    Both read through the source's driver settings.
    """
    from firecube.core.zarr.strict_compare import strict_compare_zarr_stores

    driver = source.session.driver
    source_uri = source.identity.product_uri
    found = strict_compare_zarr_stores(
        source_uri.to_str(),
        target.identity.product_uri.to_str(),
        storage_type="s3" if source_uri.is_remote() else "local",
        storage_driver=driver.driver,
        anonymous=driver.anonymous,
        driver=driver,
        a_format=planned.source.zarr_format,
        b_format=planned.zarr_format,
        expected_layout=_expected_layout(planned.layout, planned.zarr_format, planned.documents),
    )
    details = [difference.detail for difference in found.differences]
    if not details:
        report(f"verified: the output equals the source bit for bit on {len(found.arrays)} arrays")
    return details
