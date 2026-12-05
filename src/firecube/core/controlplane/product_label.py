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

"""The product label a store records once, in `.firecube/product.json`.

The first control-plane write of a store creates the stamp, and nothing rewrites it.
A store without a stamp takes the label that all its run records and held claims
agree on. Writers and claim reads refuse any other label. Only adopt settles records
that name several labels, on one of those labels; the others are read under the stamp.
"""

from __future__ import annotations

import json
import time
from collections.abc import Collection, Iterator, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from typing import Any

from firecube.core.controlplane._run_state import run_record_label
from firecube.core.controlplane._wal_reader import WalReader
from firecube.core.controlplane.types import (
    CLAIM_STATE_HELD,
    CLAIMS_DIRNAME,
    CONTROL_DIRNAME,
    PRODUCT_LABEL_FILENAME,
    RUNS_DIRNAME,
)
from firecube.core.errors import (
    CommandName,
    ManifestError,
    Message,
    Param,
    Placeholder,
    ProductLabelConflictError,
    ProductLabelMismatchError,
)
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.storage.uri import StorageUri

# The control root and label whose read-only checks a settlement preview accepts.
_PREVIEW: ContextVar[tuple[str, str] | None] = ContextVar("label_settlement", default=None)


def recorded_product_label(fs: StorageFilesystemFull, root: StorageUri) -> str | None:
    """Return the label the product at `root` records, or `None` when it records none.

    The stamp decides. Without one, the label every readable run record and held claim
    names decides.

    Raises:
        ManifestError: The stamp, a run or claim record, or the `runs/` or `claims/`
            listing cannot be read, or the stamp is malformed.
        ProductLabelConflictError: The run records and held claims name more than one label.
    """
    control_root = root.join(CONTROL_DIRNAME)
    stamped = _read_stamp(fs, control_root)
    return stamped if stamped is not None else _label_from_records(fs, control_root)


def check_product_label(
    fs: StorageFilesystemFull,
    control_root: StorageUri,
    product: str,
    *,
    run_labels: Collection[str] | None = None,
    settle: bool = False,
) -> str | None:
    """Refuse `product` unless the store under `control_root` records it or records no label.

    Reads only. Returns the stamped label, or `None` when the store has no stamp. Pass
    `run_labels`, the labels the run records name, when a scan has read them. With
    `settle`, or inside `settlement_preview` of this store and `product`, records that
    name several labels accept `product` as `_label_from_records` allows. Only adopt
    settles.

    Raises:
        ProductLabelMismatchError: The store records another label.
        ManifestError: The stamp, a run or claim record, or the `runs/` or `claims/`
            listing cannot be read, or the stamp is malformed.
        ProductLabelConflictError: The run records and held claims name more than one
            label, and they do not settle on `product`.
    """
    previewed = _PREVIEW.get() == (control_root.to_str(), product)
    return _checked_label(fs, control_root, product, run_labels, settle=settle or previewed)


@contextmanager
def settlement_preview(
    fs: StorageFilesystemFull, control_root: StorageUri, product: str
) -> Iterator[None]:
    """Let read-only label checks of the store under `control_root` accept `product` in the block.

    Only adopt uses it, to admit its run before it stamps `product`. A stamp is never
    written under it: `stamp_product_label` ignores it.

    Raises:
        ProductLabelMismatchError: The store records another label.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: The records do not settle on `product`.
    """
    _checked_label(fs, control_root, product, None, settle=True)
    token = _PREVIEW.set((control_root.to_str(), product))
    try:
        yield
    finally:
        _PREVIEW.reset(token)


def by_hand_recovery(
    product_uri: str,
    records: Sequence[str],
    *,
    label: str,
    labels_left: Collection[str],
    markers: bool = False,
) -> Message:
    """Name the control-plane records to remove by hand, then the adopt to run again.

    Only a store with no label stamp whose records name several labels gets it, because no
    recovery command runs there. Each record URI prints relative to `product_uri`.
    `labels_left` holds the labels the records still name after the removal. The adopt keeps
    `label` while it is among them or none is left; otherwise it names a label left.
    With `markers`, the text says to remove each attempt marker together with its run.
    """
    adopt = CommandName(("adopt",), library="adopt_product")
    if label in labels_left or not labels_left:
        retry = Message(
            "then run {adopt} {product_name} again.",
            adopt=adopt,
            product_name=Param("product_name", label),
        )
    else:
        left = sorted(labels_left)
        retry = Message(
            "then run {adopt} {product_name} again. Once they are removed, no record names "
            "the label {requested!r}, so adopt refuses it; the records left name {left}.",
            adopt=adopt,
            product_name=Param(
                "product_name", left[0] if len(left) == 1 else Placeholder("<label>")
            ),
            requested=label,
            left=", ".join(repr(name) for name in left),
        )
    together = ", each attempt marker together with its run" if markers else ""
    return Message(
        "\nNo recovery command runs on a store with no label stamp whose records name several "
        "labels. If no process that owns these records is running, remove them by hand"
        "{together}:{records}\n{retry}",
        together=together,
        records="".join(f"\n  {_product_relative(product_uri, record)}" for record in records),
        retry=retry,
    )


def labels_left_after_removal(
    fs: StorageFilesystemFull, control_root: StorageUri, records: Collection[str]
) -> set[str]:
    """Return the labels the run records and held claims under `control_root` name without `records`.

    A run record or claim record is left out when its URI is one of `records` or lies below
    one. Reads only.

    Raises:
        ManifestError: A run or claim record that exists, or its directory, cannot be read.
    """
    removed = [StorageUri.parse(record).path.rstrip("/") for record in records]

    def kept(uri: StorageUri) -> bool:
        return not any(uri.path == path or uri.path.startswith(f"{path}/") for path in removed)

    runs = {label for uri, label in _run_records(fs, control_root).items() if kept(uri)}
    held = {label for label, uris in _held_claims(fs, control_root).items() if any(map(kept, uris))}
    return runs | held


def _product_relative(product_uri: str, uri: str) -> str:
    """Return the path of `uri` below the product root `product_uri`, else `uri` unchanged."""
    root = StorageUri.parse(product_uri).path.rstrip("/")
    path = StorageUri.parse(uri).path
    return path[len(root) + 1 :] if path.startswith(f"{root}/") else uri


def _checked_label(
    fs: StorageFilesystemFull,
    control_root: StorageUri,
    product: str,
    run_labels: Collection[str] | None,
    *,
    settle: bool,
) -> str | None:
    """Refuse `product` as `check_product_label` does, settling only when `settle` is set.

    Raises:
        ProductLabelMismatchError: The store records another label.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: The records name several labels and do not settle.
    """
    stamped = _read_stamp(fs, control_root)
    recorded = (
        stamped
        if stamped is not None
        else _label_from_records(fs, control_root, run_labels, settle=product if settle else None)
    )
    if recorded is not None and recorded != product:
        raise _mismatch(control_root, given=product, recorded=recorded)
    return stamped


def stamp_product_label(
    fs: StorageFilesystemFull,
    control_root: StorageUri,
    product: str,
    *,
    content: bytes | None = None,
    run_labels: Collection[str] | None = None,
    settle: bool = False,
) -> str:
    """Refuse a label the store does not record, then create the stamp if the store has none.

    With `content`, the stamp is those exact bytes, such as an archived stamp. A creator
    that loses the race re-reads the stamp and proceeds only when it records `product`.
    `run_labels` and `settle` act as in `check_product_label`; a settlement preview does
    not. Returns `product`, which the stamp now records.

    Raises:
        ProductLabelMismatchError: The store records another label.
        ManifestError: The stamp, a run or claim record, or the `runs/` or `claims/`
            listing cannot be read, the stamp is malformed, or `content` is not a stamp
            that records `product`.
        ProductLabelConflictError: The run records and held claims name more than one
            label, and they do not settle on `product`.
    """
    stamp_uri = control_root.join(PRODUCT_LABEL_FILENAME)
    if content is not None and _stamp_label(content, stamp_uri) != product:
        raise ManifestError(
            f"product label stamp for {stamp_uri.to_str()} does not record {product!r}: "
            f"{content[:200]!r}"
        )
    if _checked_label(fs, control_root, product, run_labels, settle=settle) is not None:
        return product
    if content is None:
        content = json.dumps({"product": product, "stamped_at": time.time()}).encode("utf-8")
    with suppress(Exception):
        # A local create-only write needs the directory; an object store has none to make.
        fs.makedirs(control_root, exist_ok=True)
    try:
        fs.atomic_writer.write_atomic(stamp_uri, content)
    except FileExistsError:
        winner = _read_stamp(fs, control_root)
        if winner is None:
            raise ManifestError(
                f"product label stamp {stamp_uri.to_str()} existed at the create and is gone now"
            ) from None
        if winner != product:
            raise _mismatch(control_root, given=product, recorded=winner) from None
    return product


def _read_stamp(fs: StorageFilesystemFull, control_root: StorageUri) -> str | None:
    """Return the label of the stamp under `control_root`, or `None` when no stamp exists.

    Raises:
        ManifestError: The stamp cannot be read, is not JSON, or names no label.
    """
    uri = control_root.join(PRODUCT_LABEL_FILENAME)
    try:
        # Probe first: a failed read of an absent stamp would count as a storage client error.
        if not fs.exists(uri):
            return None
        raw = fs.read_bytes(uri)
    except FileNotFoundError:
        return None
    except Exception as exc:
        raise ManifestError(f"product label stamp {uri.to_str()} cannot be read: {exc}") from exc
    return _stamp_label(raw, uri)


def _stamp_label(raw: bytes, uri: StorageUri) -> str:
    """Return the label the stamp bytes `raw`, meant for `uri`, record.

    Raises:
        ManifestError: The bytes are not JSON or name no label.
    """
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ManifestError(f"product label stamp {uri.to_str()} is not JSON: {exc}") from exc
    label = payload.get("product") if isinstance(payload, dict) else None
    if not isinstance(label, str) or not label:
        raise ManifestError(
            f"product label stamp {uri.to_str()} names no product label: {raw[:200]!r}"
        )
    return label


def _label_from_records(
    fs: StorageFilesystemFull,
    control_root: StorageUri,
    run_labels: Collection[str] | None = None,
    *,
    settle: str | None = None,
) -> str | None:
    """Return the label every run record and held claim under `control_root` names, or `None`.

    `run_labels` stands for the labels of the run records, read by the caller already.
    Records that name several labels, `settle` among them, return `settle` while no held
    claim names another label. Such a claim keys its domain by that label, so a stamp
    would hide it from admission.

    Raises:
        ManifestError: A run or claim record that exists, or its directory, cannot be read.
        ProductLabelConflictError: The records name more than one label, and `settle` is
            not one of them, or a held claim names a label other than `settle`.
    """
    found = _run_labels(fs, control_root) if run_labels is None else set(run_labels)
    held_records = _held_claims(fs, control_root)
    held = set(held_records)
    labels = found | held
    if len(labels) > 1 and settle in labels and held <= {settle}:
        return settle
    if len(labels) > 1 and settle in labels:
        others = sorted(held - {settle})
        product_uri = control_root.parent().to_str()
        records = sorted(uri.to_str() for label in others for uri in held_records[label])
        raise ProductLabelConflictError(
            Message(
                "The product at {product_uri} has no label stamp, and a held claim names the "
                "label {labels}, so the label {product!r} cannot be recorded.{by_hand}",
                product_uri=product_uri,
                labels=", ".join(repr(label) for label in others),
                product=settle,
                # The named records are every held claim of another label, so `settle` stays.
                by_hand=by_hand_recovery(
                    product_uri, records, label=settle, labels_left=found | (held & {settle})
                ),
            ),
            labels=labels,
        )
    if len(labels) > 1:
        ordered = sorted(labels)
        raise ProductLabelConflictError(
            Message(
                "The runs and claims of the product at {product_uri} name more than one "
                "label, {labels}, and the product has no label stamp.",
                product_uri=control_root.parent().to_str(),
                labels=", ".join(repr(label) for label in ordered),
            ),
            labels=ordered,
        )
    return next(iter(labels), None)


def _run_labels(fs: StorageFilesystemFull, control_root: StorageUri) -> set[str]:
    """Return the labels the readable `runs/*/run.json` under `control_root` name.

    Raises:
        ManifestError: `runs/` cannot be listed, or a `run.json` that exists cannot be read.
    """
    return set(_run_records(fs, control_root).values())


def _run_records(fs: StorageFilesystemFull, control_root: StorageUri) -> dict[StorageUri, str]:
    """Return the label each readable `runs/*/run.json` under `control_root` names, by run directory.

    Reads the raw records, because the WAL reader replaces their label with the caller's.
    A run without a readable `run.json` object, or whose record names no label, is left out.

    Raises:
        ManifestError: `runs/` cannot be listed, or a `run.json` that exists cannot be read.
    """
    runs_dir = control_root.join(RUNS_DIRNAME)
    labels: dict[StorageUri, str] = {}
    for entry in _listing(fs, runs_dir):
        run_dir = WalReader._entry_to_uri(entry, runs_dir)
        raw = _read_bytes(fs, run_dir.join("run.json"))
        label = run_record_label(raw) if raw is not None else None
        if label is not None:
            labels[run_dir] = label
    return labels


def _held_claims(
    fs: StorageFilesystemFull, control_root: StorageUri
) -> dict[str, list[StorageUri]]:
    """Return the held records in `claims/` under `control_root`, by the label each names.

    A record's label begins its domain, `<label>:<category>:<name>`. A record without
    `state` is held. An unparsable record, or one that names no domain, is left out.

    Raises:
        ManifestError: `claims/` cannot be listed, or a record that exists cannot be read.
    """
    claims_dir = control_root.join(CLAIMS_DIRNAME)
    held: dict[str, list[StorageUri]] = {}
    for entry in _listing(fs, claims_dir):
        uri = WalReader._entry_to_uri(entry, claims_dir)
        payload = _read_json(fs, uri)
        if payload is None or payload.get("state", CLAIM_STATE_HELD) != CLAIM_STATE_HELD:
            continue
        domain = payload.get("domain")
        if not isinstance(domain, str) or ":" not in domain:
            continue
        product = payload.get("product")
        # The product field disambiguates a label that itself holds a colon.
        if isinstance(product, str) and product and domain.startswith(f"{product}:"):
            held.setdefault(product, []).append(uri)
        else:
            held.setdefault(domain.split(":", 1)[0], []).append(uri)
    return held


def _listing(fs: StorageFilesystemFull, directory: StorageUri) -> list[Any]:
    """List `directory` freshly; an absent directory lists as empty.

    Raises:
        ManifestError: The directory exists and cannot be listed.
    """
    if not fs.exists(directory):
        return []
    try:
        return list(fs.ls(directory, detail=False, refresh=True))  # type: ignore[attr-defined]
    except FileNotFoundError:
        return []
    except Exception as exc:
        raise ManifestError(
            f"control-plane directory {directory.to_str()} cannot be listed: {exc}"
        ) from exc


def _read_bytes(fs: StorageFilesystemFull, uri: StorageUri) -> bytes | None:
    """Return the bytes of the object at `uri`, or `None` when it is absent.

    Raises:
        ManifestError: The object exists and cannot be read.
    """
    try:
        return fs.read_bytes(uri)
    except FileNotFoundError:
        return None
    except Exception as exc:
        raise ManifestError(f"control-plane record {uri.to_str()} cannot be read: {exc}") from exc


def _read_json(fs: StorageFilesystemFull, uri: StorageUri) -> dict[str, Any] | None:
    """Return the JSON object at `uri`, or `None` when it is absent or not a JSON object.

    Raises:
        ManifestError: The object exists and cannot be read.
    """
    raw = _read_bytes(fs, uri)
    if raw is None:
        return None
    try:
        payload = json.loads(raw)
    except ValueError:
        return None
    return payload if isinstance(payload, dict) else None


def _mismatch(control_root: StorageUri, *, given: str, recorded: str) -> ProductLabelMismatchError:
    """Build the refusal of label `given` by a store that records `recorded`."""
    return ProductLabelMismatchError(
        Message(
            "Product label {given!r} is refused: the product at {product_uri} records "
            "the label {product!r}.",
            given=given,
            product=recorded,
            product_uri=control_root.parent().to_str(),
        ),
        given=given,
        recorded=recorded,
    )
