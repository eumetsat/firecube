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

"""Restore-target helpers the ZIP and Tensogram restores share.

`clear_target` empties a local restore target. `refuse_other_product_label` refuses a
target that records another product label than the archive, and `seed_product_label`
gives an unstamped target the archive's stamp through the control plane's stamp writer.
`skipped_on_restore`, `restore_order`, `refuse_damaged_ledger`, `clear_history` and
`set_restored_layout` keep a byte copy of an archive consistent with layout `ledger-v1`.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Final, cast

from firecube.core.controlplane.types import (
    ACTIVE_DIRNAME,
    ATTEMPTS_DIRNAME,
    CHECKPOINT_DIRNAME,
    CLAIMS_DIRNAME,
    CONTROL_DIRNAME,
    LEDGER_DIRNAME,
    PRODUCT_LABEL_FILENAME,
    RUNS_DIRNAME,
    SCHEMA_FILENAME,
)
from firecube.core.errors import ConfigurationError, ManifestError, Message
from firecube.core.filesystem.conditional import GUARD_FILE_NAME, is_guard_file
from firecube.core.filesystem.protocol import ConditionalWrite, PreconditionFailed

if TYPE_CHECKING:
    from firecube.core.filesystem import StorageFilesystemFull
    from firecube.core.storage.session import StorageSession

PRODUCT_LABEL_KEY = f"{CONTROL_DIRNAME}/{PRODUCT_LABEL_FILENAME}"
"""The product key of the label stamp, relative to the product root."""
SCHEMA_KEY: Final = f"{CONTROL_DIRNAME}/{SCHEMA_FILENAME}"
"""The product key of the layout document, relative to the product root."""
_MARKER_PREFIXES: Final = (
    f"{CONTROL_DIRNAME}/{ATTEMPTS_DIRNAME}/",
    f"{CONTROL_DIRNAME}/{ACTIVE_DIRNAME}/",
)
_CONTROL_PREFIX: Final = f"{CONTROL_DIRNAME}/"
_RUNS_PREFIX: Final = f"{CONTROL_DIRNAME}/{RUNS_DIRNAME}/"
_LEDGER_PREFIX: Final = f"{CONTROL_DIRNAME}/{LEDGER_DIRNAME}/"
_CHECKPOINT_PREFIX: Final = f"{CONTROL_DIRNAME}/{CHECKPOINT_DIRNAME}/"
_ENTRY_KEY: Final = re.compile(rf"\A{re.escape(_LEDGER_PREFIX)}(\d{{8}})/(\d{{20}})\.json\Z")
_MANIFEST_KEY: Final = re.compile(
    rf"\A{re.escape(_CHECKPOINT_PREFIX)}manifests/\d{{8}}/(\d{{20}})\.json\Z"
)
_SCHEMA_RETRIES: Final = 3


def skipped_on_restore(key: str) -> bool:
    """Tell whether a restore leaves an archive key out of the target.

    An attempt marker, any key of the old `active/` directory, `schema.json`, the checkpoint
    and every guard file stay out. No process in the target runs an archived attempt; the
    restore sets the layout; a checkpoint is folded again from the restored ledger; and
    Firecube never replaces a guard file.
    """
    return (
        key == SCHEMA_KEY
        or key.startswith(_CHECKPOINT_PREFIX)
        or is_run_marker_key(key)
        or is_guard_file(key)
    )


def is_run_marker_key(key: str) -> bool:
    """Tell whether a product key is an attempt marker or lies in the old `active/` directory."""
    return key.startswith(_MARKER_PREFIXES)


def holds_ledger(keys: Iterable[str]) -> bool:
    """Tell whether product keys hold a ledger entry, so the archive is of layout `ledger-v1`."""
    return any(_ENTRY_KEY.match(key) for key in keys)


LEDGER_PHASE: Final = 2
"""The `restore_order` phase of the ledger entries, the last one a restore writes."""


def restore_order(key: str) -> tuple[int, int, str]:
    """Return the sort key of the order a restore writes product keys in.

    Payload comes first, then the control plane outside the ledger, then the ledger entries
    from the highest number down. Entry 1 goes last: until it lands, a reader replays no
    restored entry, so a restore stopped earlier shows data without coverage, never the
    reverse.
    """
    if not key.startswith(_CONTROL_PREFIX):
        return 0, 0, key
    if key.startswith(_LEDGER_PREFIX):
        entry = _ENTRY_KEY.match(key)
        return LEDGER_PHASE, -int(entry.group(2)) if entry else 0, key
    return 1, 0, key


def refuse_damaged_ledger(keys: Iterable[str], archive: str) -> None:
    """Refuse an archive whose ledger and checkpoint cannot come from one store; read names only.

    A checkpoint needs ledger entries, every entry must lie in the shard of its number, and
    every manifest number must lie at or below the first gap of the ledger: the entries a
    manifest was folded from existed before it. A gap above every manifest passes.

    Raises:
        ValueError: The archive holds such a ledger.
    """
    numbers: set[int] = set()
    manifests: list[int] = []
    checkpoint = False
    for key in keys:
        if entry := _ENTRY_KEY.match(key):
            shard, n = int(entry.group(1)), int(entry.group(2))
            if n < 1 or shard != n // _ledger_shard_size():
                raise ValueError(
                    f"Archive {archive} holds the ledger entry {key!r} outside its shard; "
                    "the archive is damaged"
                )
            numbers.add(n)
        elif key.startswith(_CHECKPOINT_PREFIX):
            checkpoint = True
            if manifest := _MANIFEST_KEY.match(key):
                manifests.append(int(manifest.group(1)))
    if checkpoint and not numbers:
        raise ValueError(
            f"Archive {archive} holds a ledger checkpoint but no ledger entry; the archive is "
            "damaged"
        )
    head = 0
    while head + 1 in numbers:
        head += 1
    if manifests and max(manifests) > head:
        raise ValueError(
            f"Archive {archive} holds checkpoint {max(manifests)} but its ledger ends at entry "
            f"{head}; the archive lost ledger entries and is damaged"
        )


def holds_history(keys: Iterable[str]) -> bool:
    """Tell whether product keys hold a run record or a ledger entry."""
    return any(key.startswith((_RUNS_PREFIX, _LEDGER_PREFIX)) for key in keys)


def clear_history(target_path: Path) -> None:
    """Remove the ledger and the checkpoint of a local target; every guard file stays.

    A byte copy of an archive's history then never mixes with the entries of the target's.
    """
    control = target_path / CONTROL_DIRNAME
    for name in (LEDGER_DIRNAME, CHECKPOINT_DIRNAME):
        directory = control / name
        _refuse_symlinked_kept_paths(target_path, {directory})
        if directory.is_dir():
            _remove_all_except(directory, set())


def set_restored_layout(session: StorageSession, keys: Iterable[str]) -> None:
    """Make the restored product's `schema.json` name the layout of the restored keys.

    Keys with a ledger entry make it `ledger-v1`. Keys with run records and no ledger make it
    the layout before the ledger, which the next writer upgrades. Other keys change nothing.

    Raises:
        ManifestError: Another writer kept changing `schema.json`.
    """
    # Call-time imports: the control-plane modules stay out of the archive modules' import.
    from firecube.core.controlplane._ledger import (
        LEGACY_LAYOUT,
        LEGACY_SCHEMA_VERSION,
        LayoutMode,
        ledger_schema_bytes,
    )

    found = list(keys)
    if holds_ledger(found):
        _write_layout(session, LayoutMode.LEDGER, ledger_schema_bytes)
    elif any(key.startswith(_RUNS_PREFIX) for key in found):
        document = {
            "schema_version": LEGACY_SCHEMA_VERSION,
            "layout": LEGACY_LAYOUT,
            "created_at": time.time(),
        }
        _write_layout(session, LayoutMode.LEGACY, lambda: json.dumps(document).encode("utf-8"))


def _write_layout(session: StorageSession, mode: object, data: Callable[[], bytes]) -> None:
    """Write `schema.json` unless it names `mode`; create it or swap it by compare-and-swap."""
    from firecube.core.controlplane._ledger import layout_of

    fs = cast("StorageFilesystemFull", session.fs())
    uri = session.product.control_root_uri.join(SCHEMA_FILENAME)
    if ConditionalWrite not in fs.capabilities():
        found = fs.read_bytes(uri) if fs.exists(uri) else None
        if found is None or layout_of(found) is not mode:
            fs.atomic_writer.replace_atomic(uri, data())
        return
    writes = cast(ConditionalWrite, fs)
    for _ in range(_SCHEMA_RETRIES):
        try:
            raw, validator = writes.read_snapshot(uri)
        except FileNotFoundError:
            raw, validator = None, None
        if raw is not None and layout_of(bytes(raw)) is mode:
            return
        try:
            if validator is None:
                writes.create_if_absent(uri, data())
            else:
                writes.compare_replace(uri, validator, data())
            return
        except (FileExistsError, PreconditionFailed):
            continue
    raise ManifestError(
        Message(
            "The schema.json of {product_uri} changed under the restore {count} times; "
            "restore again.",
            product_uri=session.product.product_uri.to_str(),
            count=_SCHEMA_RETRIES,
        )
    )


def _ledger_shard_size() -> int:
    from firecube.core.controlplane._ledger import SHARD_SIZE

    return SHARD_SIZE


def refuse_other_product_label(session: StorageSession, label: str) -> None:
    """Refuse `label` unless the session's product records it or records no label.

    Reads only.

    Raises:
        ProductLabelMismatchError: The product records another label.
        ProductLabelConflictError: An unstamped product's records name several labels.
        ManifestError: The stamp or a control-plane record cannot be read.
    """
    # Call-time imports: the control-plane modules stay out of the archive modules' import.
    from firecube.core.controlplane.product_label import check_product_label

    check_product_label(
        cast("StorageFilesystemFull", session.fs()), session.product.control_root_uri, label
    )


def seed_product_label(session: StorageSession, label: str, stamp: bytes) -> None:
    """Stamp the product with an archive's stamp bytes through `stamp_product_label`.

    A product that already records `label` keeps its own stamp.

    Raises:
        ProductLabelMismatchError: The product records another label.
        ProductLabelConflictError: An unstamped product's records name several labels.
        ManifestError: A control-plane record cannot be read, or `stamp` does not record `label`.
    """
    from firecube.core.controlplane.product_label import stamp_product_label

    fs = cast("StorageFilesystemFull", session.fs())
    stamp_product_label(fs, session.product.control_root_uri, label, content=stamp)


def clear_target(target_path: Path, *, keep_run_id: str | None) -> None:
    """Empty a restore target directory but keep the restore's own control-plane state.

    The kept entries are ``.firecube/claims/``, ``.firecube/schema.json``,
    ``.firecube/product.json`` and, when ``keep_run_id`` is given,
    ``.firecube/runs/<keep_run_id>/`` and the run's own attempt markers in
    ``.firecube/attempts/``. Every guard file `.firecube-claims.lock` stays, with the
    directory that holds it. Everything else goes: other runs, the ledger, the checkpoint,
    other attempt markers and a leftover ``.firecube/active/``.

    Raises:
        ConfigurationError: If the target, a kept entry or a directory holding one
            is a symlink; nothing is removed.
    """
    control = target_path / CONTROL_DIRNAME
    kept = {control / CLAIMS_DIRNAME, control / SCHEMA_FILENAME, control / PRODUCT_LABEL_FILENAME}
    if keep_run_id is not None:
        kept.add(control / RUNS_DIRNAME / keep_run_id)
        kept.update(_own_attempt_markers(control, keep_run_id))
    _refuse_symlinked_kept_paths(target_path, kept)
    _remove_all_except(target_path, kept)


def clear_target_through(session: StorageSession, *, keep_run_id: str | None) -> bool:
    """Empty the session's product through its driver, keeping what `clear_target` keeps.

    A product whose objects all lie under ``.firecube/`` is not a store yet and stays as it
    is. Guard files are never listed, so none is removed. Returns whether it held a store.
    """
    product_uri = session.product.product_uri
    root = product_uri.to_str().rstrip("/") + "/"
    listed = [(uri, uri.to_str()[len(root) :]) for uri in session.find(product_uri)]
    if all(key.startswith(_CONTROL_PREFIX) for _uri, key in listed):
        return False
    for uri, key in listed:
        if not _kept_on_clear(key, keep_run_id):
            session.delete_literal(uri)
    return True


def _kept_on_clear(key: str, keep_run_id: str | None) -> bool:
    """Tell whether a product key is one `clear_target` keeps."""
    from firecube.core.controlplane._ledger import escape_run_id

    kept = (
        key.startswith(f"{CONTROL_DIRNAME}/{CLAIMS_DIRNAME}/")
        or key in (SCHEMA_KEY, PRODUCT_LABEL_KEY)
        or is_guard_file(key)
    )
    if kept or keep_run_id is None:
        return kept
    return key.startswith(
        (
            f"{_RUNS_PREFIX}{keep_run_id}/",
            f"{CONTROL_DIRNAME}/{ATTEMPTS_DIRNAME}/{escape_run_id(keep_run_id)}~",
        )
    )


def _own_attempt_markers(control: Path, run_id: str) -> set[Path]:
    """Return the attempt markers of ``run_id`` in ``control``'s `attempts/` directory."""
    # Call-time import: the control-plane modules stay out of the archive modules' import.
    from firecube.core.controlplane._ledger import escape_run_id

    attempts = control / ATTEMPTS_DIRNAME
    prefix = f"{escape_run_id(run_id)}~"
    try:
        entries = list(attempts.iterdir())
    except FileNotFoundError:
        return set()
    return {p for p in entries if p.name.startswith(prefix) and p.name.endswith(".json")}


def _refuse_symlinked_kept_paths(target_path: Path, kept: set[Path]) -> None:
    """Raise ConfigurationError when a kept path or a directory above it is a symlink.

    The check stops at the target. Clearing walks into those directories, so a symlink would
    lead it outside the target.
    """
    for path in sorted(kept):
        for node in (path, *path.parents):
            if node.is_symlink():
                raise ConfigurationError(
                    f"Restore target {target_path} holds a symlink at {node}; refusing to "
                    "clear it, because the restore would follow it outside the target"
                )
            if node == target_path:
                break


def _remove_all_except(directory: Path, kept: set[Path]) -> None:
    """Remove every entry under ``directory`` except the paths in ``kept`` and their ancestors.

    An entry named `.firecube-claims.lock` stays, whatever it is, and so does the directory
    that holds it. Any other symlink is unlinked, never followed; any other directory left
    empty goes.
    """
    for entry in directory.iterdir():
        if entry in kept or entry.name == GUARD_FILE_NAME:
            continue
        if entry.is_symlink() or not entry.is_dir():
            entry.unlink()
        else:
            _remove_all_except(entry, kept)
            if not any(entry in path.parents for path in kept) and not any(entry.iterdir()):
                entry.rmdir()
