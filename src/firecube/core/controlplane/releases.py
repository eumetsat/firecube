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

"""Named releases of a product, kept under .firecube/releases/.

A release binds a version string to one coherent metadata snapshot and one
inventory. A copied release names its artifact, a pinned one pins object
versions. Layout below .firecube/releases/:

  <key>.json          one release record, created once and never rewritten
  refs/current.json   the version of the current release, published last

<key> is the version with `%` written `%25`, `/` written `%2F` and a leading
`.` written `%2E`; the empty version is the key `%`. The record keeps the
version verbatim. `check_storable` refuses a version whose record the
storage drivers cannot write, list or read. `artifact_documents` gives the
bytes an artifact holds beyond its inventory. Only the ChunkManager facade
calls the I/O functions here.
"""

from __future__ import annotations

import json
import os
import posixpath
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from firecube.core.controlplane._content_addressed import makedirs as _makedirs
from firecube.core.controlplane._content_addressed import publish as _publish
from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    EVENT_RUN_STARTED,
    INVENTORIES_DIRNAME,
    RELEASES_DIRNAME,
    Inventory,
    canonical_json_bytes,
)
from firecube.core.errors import ConfigurationError, ControlPlaneCorruptionError, ManifestError
from firecube.core.filesystem.protocol import StorageFilesystemFull
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.migration import AppliedMetadataRevision

RELEASE_SCHEMA_VERSION: Final = "v2"
REFS_DIRNAME: Final = "refs"
CURRENT_REF_FILENAME: Final = "current.json"
EMPTY_VERSION_KEY: Final = "%"
RELEASE_KIND_COPIED: Final = "copied"
RELEASE_KIND_PINNED: Final = "pinned"
ReleaseKind = Literal["copied", "pinned"]
"""How a release keeps its bytes: in a copied artifact, or as pinned object versions."""

_RECORD_SUFFIX: Final = ".json"
# The obstore local writer first creates `<name>#<n>`, where <n> is a decimal counter
# starting at 1. Its width is not established; `#` and 20 digits, the length of the
# largest unsigned 64-bit number, take 21 bytes. The fsspec temporaries have fixed names.
_WRITER_SUFFIX_RESERVE: Final = 21
# The longest object key that S3 takes, in UTF-8 bytes.
_S3_KEY_MAX_BYTES: Final = 1024
# obstore refuses an ASCII control character in a path, and its listing of a directory
# fails whole when one name there holds one.
_CONTROL_CHARACTERS: Final = re.compile(r"[\x00-\x1f\x7f]")
# s3fs reads `?versionId=` in a key as an object-version query and cuts the key there.
_S3FS_VERSION_QUERY: Final = "?versionId="
_RECORD_FIELDS: Final = (
    "version",
    "created_at",
    "kind",
    "snapshot",
    "inventory",
    "artifact",
    "metadata_revisions",
    "note",
    "created_by_run",
)
_REVISION_FIELDS: Final = ("id", "distribution", "version", "run")
CURRENT_REF_KEY: Final = posixpath.join(
    CONTROL_DIRNAME, RELEASES_DIRNAME, REFS_DIRNAME, CURRENT_REF_FILENAME
)
"""The product-relative key of `refs/current.json`."""


class ReleaseNotFoundError(ManifestError):
    """The product has no release of that version, or no current release.

    Attributes:
        version: The version asked for, or `None` when the current release was asked for.
    """

    def __init__(self, message: str, *, version: str | None) -> None:
        self.version = version
        super().__init__(message)


class ReleaseExistsError(ManifestError):
    """A record of the version exists already; a release record is created once.

    Attributes:
        version: The version.
        snapshot: The snapshot id the existing record names.
    """

    def __init__(self, message: str, *, version: str, snapshot: str) -> None:
        self.version = version
        self.snapshot = snapshot
        super().__init__(message)


class ReleaseVersionUnstorableError(ConfigurationError):
    """The storage drivers cannot write, list or read the record of the version.

    This is a storage limit, not a rule of version names.

    Attributes:
        version: The version.
    """

    def __init__(self, message: str, *, version: str) -> None:
        self.version = version
        super().__init__(message)


@dataclass(frozen=True)
class StoredRelease:
    """One release record, as stored in `.firecube/releases/<key>.json`.

    Attributes:
        version: The release name, verbatim.
        created_at: Unix time in seconds when the release run built the record.
        kind: `"copied"` or `"pinned"`.
        snapshot: The id of the coherent metadata snapshot the release names.
        inventory: The id of the digest inventory, or of the version inventory when pinned.
        artifact: The URI of the artifact of a copied release; `None` when pinned.
        metadata_revisions: The metadata revisions completed runs applied, oldest first.
        note: The free text given at creation, or `None`.
        created_by_run: The id of the maintenance run that wrote the record.
    """

    version: str
    created_at: float
    kind: ReleaseKind
    snapshot: str
    inventory: str
    artifact: str | None
    metadata_revisions: tuple[AppliedMetadataRevision, ...]
    note: str | None
    created_by_run: str


@dataclass(frozen=True)
class ReleaseVerification:
    """How the live metadata documents differ from a release's snapshot.

    Only metadata documents are compared. An edit of chunk bytes is not seen.

    Attributes:
        version: The release version.
        snapshot: The snapshot id the release names.
        added: Paths the store holds and the snapshot lacks.
        removed: Paths the snapshot holds and the store lacks.
        changed: Paths both hold with different bytes.
    """

    version: str
    snapshot: str
    added: tuple[str, ...]
    removed: tuple[str, ...]
    changed: tuple[str, ...]

    @property
    def matches(self) -> bool:
        """Whether the live documents equal the snapshot's, path for path and byte for byte."""
        return not (self.added or self.removed or self.changed)


def releases_root(product_root: StorageUri) -> StorageUri:
    """Return the `.firecube/releases/` directory of a product root."""
    return product_root.join(CONTROL_DIRNAME, RELEASES_DIRNAME)


def release_key(version: str) -> str:
    """Return the file stem of a version's record: one path segment that no other version shares.

    Raises:
        TypeError: `version` is not a string.
    """
    if not isinstance(version, str):
        raise TypeError(f"a release version is a string, not {type(version).__name__}")
    if version == "":
        # No other version encodes to a bare `%`: every encoded `%` is followed by two hex digits.
        return EMPTY_VERSION_KEY
    key = version.replace("%", "%25").replace("/", "%2F")
    return f"%2E{key[1:]}" if key.startswith(".") else key


def _nearest_directory(path: str) -> str:
    """Return `path`, or its nearest ancestor that exists as a directory."""
    while not os.path.isdir(path):
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    return path


def _local_limit(directory: str, name: str) -> int | None:
    """Return the `os.pathconf` limit `name` of the filesystem holding `directory`, or `None`."""
    try:
        limit = os.pathconf(directory, name)
    except (OSError, ValueError):
        return None
    return limit if limit > 0 else None


def check_storable(root: StorageUri, version: str) -> None:
    """Refuse a version whose record the storage drivers cannot write, list or read.

    Run it before any write of a release. It refuses ASCII control characters, which
    obstore cannot hold in a path. A local record name needs 21 bytes spare for the
    obstore writer's temporary name. The limits come from `os.pathconf` on the target.
    An S3 object key takes at most 1024 bytes and no `?versionId=`, which s3fs cuts
    off. The version grammar stays open: only these storage limits refuse.

    Raises:
        TypeError: `version` is not a string.
        UnicodeEncodeError: `version` cannot be encoded as UTF-8.
        ReleaseVersionUnstorableError: A driver cannot write, list or read the record.
    """
    name = f"{release_key(version)}{_RECORD_SUFFIX}"
    record = root.join(name)
    size = len(name.encode("utf-8"))
    controls = sorted(set(_CONTROL_CHARACTERS.findall(version)))
    if controls:
        raise ReleaseVersionUnstorableError(
            f"release version {version!r} cannot be stored: it contains "
            f"{', '.join(repr(char) for char in controls)}, and the obstore driver cannot "
            "write, list or read a path that holds an ASCII control character",
            version=version,
        )
    if root.protocol == "file":
        directory = _nearest_directory(root.path)
        name_max = _local_limit(directory, "PC_NAME_MAX")
        if name_max is not None and size + _WRITER_SUFFIX_RESERVE > name_max:
            raise ReleaseVersionUnstorableError(
                f"release version {version!r} cannot be stored: its record name takes "
                f"{size} bytes, and the filesystem at {directory} takes names of at most "
                f"{name_max} bytes, {_WRITER_SUFFIX_RESERVE} of them kept for the "
                "writer's temporary name",
                version=version,
            )
        path_max = _local_limit(directory, "PC_PATH_MAX")
        path_size = len(record.path.encode("utf-8")) + _WRITER_SUFFIX_RESERVE
        if path_max is not None and path_size >= path_max:
            raise ReleaseVersionUnstorableError(
                f"release version {version!r} cannot be stored: the path of its record "
                f"and the writer's temporary name take {path_size} bytes, and the "
                f"filesystem at {directory} takes paths shorter than {path_max} bytes",
                version=version,
            )
    elif record.protocol == "s3":
        key_size = len(record.path.lstrip("/").encode("utf-8"))
        if key_size > _S3_KEY_MAX_BYTES:
            raise ReleaseVersionUnstorableError(
                f"release version {version!r} cannot be stored: the object key of its "
                f"record takes {key_size} bytes, and S3 takes keys of at most "
                f"{_S3_KEY_MAX_BYTES} bytes",
                version=version,
            )
        if _S3FS_VERSION_QUERY in name:
            raise ReleaseVersionUnstorableError(
                f"release version {version!r} cannot be stored: it contains "
                f"{_S3FS_VERSION_QUERY!r}, and the fsspec driver reads an S3 key from there "
                "on as an object-version query",
                version=version,
            )


def _record_uri(root: StorageUri, version: str) -> StorageUri:
    return root.join(f"{release_key(version)}{_RECORD_SUFFIX}")


def _current_uri(root: StorageUri) -> StorageUri:
    return root.join(REFS_DIRNAME, CURRENT_REF_FILENAME)


def record_payload(release: StoredRelease) -> dict[str, Any]:
    """Return the JSON object stored for a release record."""
    return {
        "schema_version": RELEASE_SCHEMA_VERSION,
        "version": release.version,
        "created_at": release.created_at,
        "kind": release.kind,
        "snapshot": release.snapshot,
        "inventory": release.inventory,
        "artifact": release.artifact,
        "metadata_revisions": [
            {
                "id": item.id,
                "distribution": item.distribution,
                "version": item.version,
                "run": item.run,
            }
            for item in release.metadata_revisions
        ],
        "note": release.note,
        "created_by_run": release.created_by_run,
    }


def record_bytes(release: StoredRelease) -> bytes:
    """Return the bytes of a release's record file, as `create_record` writes them."""
    return canonical_json_bytes(record_payload(release))


def current_ref_bytes(version: str) -> bytes:
    """Return the bytes of a `refs/current.json` that names `version`."""
    return canonical_json_bytes({"schema_version": RELEASE_SCHEMA_VERSION, "version": version})


def record_key(version: str) -> str:
    """Return the product-relative key of the record of `version`."""
    return posixpath.join(
        CONTROL_DIRNAME, RELEASES_DIRNAME, f"{release_key(version)}{_RECORD_SUFFIX}"
    )


def artifact_documents(release: StoredRelease, inventory: Inventory) -> dict[str, bytes]:
    """Return the objects a copied release's artifact holds beyond its inventory, by key.

    They are the release's record, its inventory file and a `refs/current.json` naming
    it. The ref replaces the one the inventory lists, if any.

    Raises:
        ControlPlaneCorruptionError: `inventory` does not serialise to the id the record names.
    """
    from firecube.core.controlplane._content_addressed import sha256_hex
    from firecube.core.controlplane.inventories import inventory_payload

    data = canonical_json_bytes(inventory_payload(inventory))
    if sha256_hex(data) != release.inventory:
        raise ControlPlaneCorruptionError(
            f"the inventory of release {release.version!r} does not serialise to the id "
            f"{release.inventory} its record names"
        )
    inventory_key = posixpath.join(
        CONTROL_DIRNAME, RELEASES_DIRNAME, INVENTORIES_DIRNAME, f"{release.inventory}.json"
    )
    return {
        record_key(release.version): record_bytes(release),
        inventory_key: data,
        CURRENT_REF_KEY: current_ref_bytes(release.version),
    }


def _load_json(data: bytes, uri: StorageUri) -> dict[str, Any]:
    try:
        content = json.loads(data)
    except (ValueError, RecursionError) as exc:
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not valid JSON: {exc}") from exc
    if not isinstance(content, dict):
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not a JSON object")
    if content.get("schema_version") != RELEASE_SCHEMA_VERSION:
        raise ControlPlaneCorruptionError(
            f"Unsupported release schema version in {uri.to_str()}: "
            f"{content.get('schema_version')!r}"
        )
    return content


def _optional_str(value: Any, name: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise TypeError(f"{name} is not a string or null")
    return value


def _metadata_revision(item: Any) -> AppliedMetadataRevision:
    if not isinstance(item, dict) or set(item) != set(_REVISION_FIELDS):
        raise TypeError(f"a metadata revision entry holds exactly {', '.join(_REVISION_FIELDS)}")
    if not all(isinstance(item[name], str) for name in _REVISION_FIELDS):
        raise TypeError("a metadata revision entry holds strings only")
    return AppliedMetadataRevision(
        id=item["id"], distribution=item["distribution"], version=item["version"], run=item["run"]
    )


def _release_from_payload(content: Mapping[str, Any], uri: StorageUri) -> StoredRelease:
    try:
        missing = [name for name in _RECORD_FIELDS if name not in content]
        if missing:
            raise KeyError(", ".join(missing))
        version, snapshot, run = content["version"], content["snapshot"], content["created_by_run"]
        inventory = content["inventory"]
        if not all(isinstance(value, str) for value in (version, snapshot, run, inventory)):
            raise TypeError("version, snapshot, inventory and created_by_run must be strings")
        kind, artifact = content["kind"], content["artifact"]
        if kind == RELEASE_KIND_COPIED:
            if not isinstance(artifact, str) or not artifact:
                raise TypeError("a copied release names its artifact")
        elif kind == RELEASE_KIND_PINNED:
            if artifact is not None:
                raise TypeError("a pinned release names no artifact")
        else:
            raise ValueError(
                f"kind {kind!r} is not {RELEASE_KIND_COPIED!r} or {RELEASE_KIND_PINNED!r}"
            )
        revisions = content["metadata_revisions"]
        if not isinstance(revisions, list):
            raise TypeError("metadata_revisions is not a list")
        return StoredRelease(
            version=version,
            created_at=float(content["created_at"]),
            kind=kind,
            snapshot=snapshot,
            inventory=inventory,
            artifact=artifact,
            metadata_revisions=tuple(_metadata_revision(item) for item in revisions),
            note=_optional_str(content["note"], "note"),
            created_by_run=run,
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not a release record: {exc}") from exc


def find_release(fs: StorageFilesystemFull, root: StorageUri, version: str) -> StoredRelease | None:
    """Return the record of `version`, or `None` when the product has none.

    Raises:
        ControlPlaneCorruptionError: The record does not parse or names another version.
    """
    uri = _record_uri(root, version)
    try:
        data = fs.read_bytes(uri)
    except FileNotFoundError:
        return None
    release = _release_from_payload(_load_json(data, uri), uri)
    if release.version != version:
        raise ControlPlaneCorruptionError(
            f"{uri.to_str()} records version {release.version!r}, not {version!r}"
        )
    return release


def create_record(fs: StorageFilesystemFull, root: StorageUri, release: StoredRelease) -> None:
    """Create the record of a release once; an existing record is never rewritten.

    Raises:
        ReleaseExistsError: A record of the version exists; nothing is written.
    """
    uri = _record_uri(root, release.version)
    _makedirs(fs, uri.parent())
    try:
        fs.atomic_writer.write_atomic(uri, record_bytes(release))
    except FileExistsError:
        existing = find_release(fs, root, release.version)
        raise ReleaseExistsError(
            f"release {release.version!r} exists already and names snapshot "
            f"{'<unreadable>' if existing is None else existing.snapshot}",
            version=release.version,
            snapshot="" if existing is None else existing.snapshot,
        ) from None


def read_current_version(fs: StorageFilesystemFull, root: StorageUri) -> str | None:
    """Return the version `refs/current.json` names, or `None` when the product has no release.

    Raises:
        ControlPlaneCorruptionError: The ref does not parse.
    """
    uri = _current_uri(root)
    try:
        data = fs.read_bytes(uri)
    except FileNotFoundError:
        return None
    version = _load_json(data, uri).get("version")
    if not isinstance(version, str):
        raise ControlPlaneCorruptionError(f"{uri.to_str()} names no release version")
    return version


def require_current(release: StoredRelease | None, product: str) -> StoredRelease:
    """Return the current release `release`; refuse when the product has none.

    Raises:
        ReleaseNotFoundError: `release` is `None`.
    """
    if release is None:
        raise ReleaseNotFoundError(f"product {product} has no current release", version=None)
    return release


def publish_current(fs: StorageFilesystemFull, root: StorageUri, version: str) -> None:
    """Replace `refs/current.json` so it names `version`; a reader sees the old or the new ref."""
    _publish(fs, _current_uri(root), current_ref_bytes(version))


def list_records(fs: StorageFilesystemFull, root: StorageUri) -> list[StoredRelease]:
    """Read every release record, sorted by `created_at` and then by version.

    A name that starts with `.` is an interrupted write's temporary and is skipped.
    Each record is read by its listed name, so `#`, `?` and `%` stay literal.
    """
    # ``ls`` is on both drivers but not on the protocol. ``refresh=True`` bypasses the
    # s3fs listing cache. ``find`` would turn each listed path back into a URI, and the
    # fsspec driver reads `#` and `?` there as a fragment and a query.
    try:
        entries = fs.ls(root, detail=True, refresh=True)  # pyright: ignore[reportAttributeAccessIssue]
    except FileNotFoundError:
        return []
    releases: list[StoredRelease] = []
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("type") != "file":
            continue
        name = str(entry.get("name") or "").rstrip("/").rpartition("/")[2]
        if name.startswith(".") or not name.endswith(_RECORD_SUFFIX):
            continue
        uri = root.join(name)
        data = fs.read_bytes(uri)
        release = _release_from_payload(_load_json(data, uri), uri)
        if f"{release_key(release.version)}{_RECORD_SUFFIX}" != name:
            raise ControlPlaneCorruptionError(
                f"{uri.to_str()} records version {release.version!r}, which has another key"
            )
        releases.append(release)
    return sorted(releases, key=lambda release: (release.created_at, release.version))


def latest_producer(
    entries: Sequence[Mapping[str, Any]],
    read_events: Callable[[Mapping[str, Any]], Iterable[Mapping[str, Any]]],
) -> tuple[str, dict[str, Any]] | None:
    """Return `(run_id, producer)` of the latest-started run whose `run_started` event records one.

    `entries` are run entries with `run_id` and `started_at`; `read_events` reads one
    run's WAL events. Runs are read newest first, and the first producer found wins.
    """
    ordered = sorted(
        entries,
        key=lambda entry: (float(entry.get("started_at", 0.0) or 0.0), str(entry.get("run_id"))),
        reverse=True,
    )
    for entry in ordered:
        for event in read_events(entry):
            if event.get("event_type") != EVENT_RUN_STARTED:
                continue
            meta = event.get("meta")
            producer = meta.get("producer") if isinstance(meta, Mapping) else None
            if isinstance(producer, dict):
                return str(entry.get("run_id")), dict(producer)
    return None


def compare_documents(
    version: str,
    snapshot: str,
    captured: Iterable[tuple[str, str]],
    live: Iterable[tuple[str, str]],
) -> ReleaseVerification:
    """Compare `(path, digest)` pairs of the live documents with those a snapshot captured."""
    old, new = dict(captured), dict(live)
    return ReleaseVerification(
        version=version,
        snapshot=snapshot,
        added=tuple(sorted(new.keys() - old.keys())),
        removed=tuple(sorted(old.keys() - new.keys())),
        changed=tuple(sorted(path for path in old.keys() & new.keys() if old[path] != new[path])),
    )
