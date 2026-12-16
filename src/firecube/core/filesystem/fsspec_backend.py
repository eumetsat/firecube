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

from __future__ import annotations

import contextlib
import datetime
import errno
import hashlib
import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from firecube.core.filesystem import conditional, publication, staging
from firecube.core.filesystem.protocol import (
    HASH_BLOCK_BYTES,
    AtomicPublish,
    AtomicWriter,
    CompareDelete,
    ConditionalWrite,
    Multipart,
    MultipartUploader,
    ObjectVersion,
    ObjectVersions,
    PreconditionFailed,
    StagedUpload,
    StagedUploads,
    unquoted_etag,
)
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

log = logging.getLogger(__name__)

# S3 returns at most 1000 entries per ListObjectVersions page.
LIST_VERSIONS_PAGE_SIZE = 1000

_BUCKET_VERSIONING_STATES = {"Enabled": "enabled", "Suspended": "suspended"}


def _is_hidden_path(path: str) -> bool:
    """Return True for a reserved name that listings leave out: a publication temporary or a guard."""
    return publication.is_publication_temp(path) or conditional.is_guard_file(path)


def _is_hidden_listing_entry(entry: Any) -> bool:
    name = entry.get("name", "") if isinstance(entry, dict) else entry
    return _is_hidden_path(str(name))


def _range_header(start: int | None, end: int | None) -> str | None:
    """Return the HTTP ``Range`` value of bytes ``start`` up to ``end``, exclusive, or None.

    Raises:
        ValueError: ``start`` is negative, or ``end`` is not after ``start``.
    """
    if start is None and end is None:
        return None
    first = 0 if start is None else start
    if first < 0:
        raise ValueError(f"a byte range starts at 0 or later, got start={start!r}")
    if end is None:
        return f"bytes={first}-"
    if end <= first:
        raise ValueError(f"a byte range ends after it starts, got start={start!r}, end={end!r}")
    return f"bytes={first}-{end - 1}"


def _require_etag(etag: str | None, uri: StorageUri) -> str:
    """Return ``etag``; raise ``OSError`` when the store reported none, as no compare could use it."""
    if not etag:
        raise OSError(f"the store returned no ETag for {uri.to_str()}")
    return etag


def _create_publication_temp(directory: str) -> tuple[int, str]:
    """Create an exclusive, owner-only reserved publication temporary in ``directory``.

    Return its open file descriptor and path. The mode is the one ``mkstemp`` gives.
    """
    tmp = os.path.join(directory, publication.publication_temp_name())
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    return fd, tmp


_CONFLICT_CODES = ("ConcurrentModification",)
_CONFLICT_STATUSES = (409,)


def _is_precondition_failed(exc: BaseException, *, conflict_refuses: bool = True) -> bool:
    """True if ``exc`` (or a cause in its chain) is an S3 refused conditional write.

    A refusal is HTTP 412 ``PreconditionFailed``. With ``conflict_refuses`` it is also HTTP 409
    ``ConcurrentModification``, which Ceph answers. Pass ``False`` when the failed request may
    have been unconditional, because a 409 there says nothing about an existing object.
    s3fs implements exclusive-create ("xb") as a conditional ``PutObject``
    (``If-None-Match: *``). When a concurrent writer already created the object
    the store returns HTTP 412 ``PreconditionFailed``, which s3fs surfaces as an
    ``OSError(EINVAL)`` whose ``__cause__`` is a botocore ``ClientError`` carrying
    that error code. EINVAL (22) is NOT EEXIST (17), so the plain errno check
    misses it; we duck-type on the botocore response dict instead, which keeps
    this module free of a hard botocore import.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        response = getattr(current, "response", None)
        if isinstance(response, dict):
            code = response.get("Error", {}).get("Code")
            status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("PreconditionFailed", "412") or status == 412:
                return True
            if conflict_refuses and (code in _CONFLICT_CODES or status in _CONFLICT_STATUSES):
                return True
        current = current.__cause__ or current.__context__
    return False


def _raise_compare_refusal(exc: OSError, uri: StorageUri) -> None:
    """Raise `PreconditionFailed` when ``exc`` is the store refusing an ``If-Match`` request.

    A 412 means the ETag differs. A ``NoSuchKey`` means the object is missing.
    Any other error returns, and the caller re-raises it.
    """
    if _is_precondition_failed(exc):
        raise PreconditionFailed(
            uri.to_str(), "the object changed since the validator was read"
        ) from exc
    if _has_error_code(exc, "NoSuchKey"):
        raise PreconditionFailed(uri.to_str(), "the object does not exist") from exc


def _error_responses(exc: BaseException) -> list[dict[str, Any]]:
    """Return the botocore response dicts in the cause chain of ``exc``, outermost first."""
    responses: list[dict[str, Any]] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        response = getattr(current, "response", None)
        if isinstance(response, dict):
            responses.append(response)
        current = current.__cause__ or current.__context__
    return responses


def _has_error_code(exc: BaseException, code: str) -> bool:
    """Return True when a botocore response in the cause chain of ``exc`` carries ``code``."""
    return any(response.get("Error", {}).get("Code") == code for response in _error_responses(exc))


def _delete_marker_headers(exc: BaseException) -> dict[str, Any] | None:
    """Return the headers of the first error response in the cause chain of ``exc`` that marks a delete marker."""
    for response in _error_responses(exc):
        headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
        if str(headers.get("x-amz-delete-marker", "")).lower() == "true":
            return headers
    return None


def _json_ready(value: Any) -> Any:
    """Return ``value`` with every datetime written as an ISO 8601 string."""
    if isinstance(value, dict):
        return {str(key): _json_ready(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]
    if isinstance(value, datetime.date):
        return value.isoformat()
    return value


def _listed_version(entry: dict[str, Any], *, is_delete_marker: bool) -> ObjectVersion:
    """Build an `ObjectVersion` from one ``Versions`` or ``DeleteMarkers`` entry of a listing."""
    size = entry.get("Size")
    return ObjectVersion(
        key=entry["Key"],
        version_id=entry.get("VersionId"),
        is_latest=entry.get("IsLatest"),
        is_delete_marker=is_delete_marker,
        size=None if is_delete_marker or size is None else int(size),
        etag=None if is_delete_marker else entry.get("ETag"),
    )


class FsspecAtomicWriter:
    """Atomic create-if-not-exists for fsspec backends.

    The publish must be atomic in BOTH existence and *content*: a concurrent
    reader must observe either no file or the fully-written file, never a
    zero-length file mid-write. This matters because losers in
    ``ChunkManager.ensure_resolved_index`` read ``current.json`` *outside*
    the write claim the instant they observe ``ClaimConflictError``, i.e. while
    the winner is still inside its write.

    - S3 via s3fs: ``open(path, "xb")`` buffers the body and emits a single
      conditional ``PutObject`` (``If-None-Match: *``) on close. The object
      appears whole-or-not-at-all and a lost race returns HTTP 412
      PreconditionFailed, so existence and content are atomic together.
    - Local filesystem: ``open(path, "xb")`` is NOT content-atomic — O_EXCL
      makes the *name* appear atomically but the file is created empty and
      filled incrementally, leaving a window where a reader sees a 0-byte file
      (manifests as ``ManifestError`` "is not valid JSON: ... char 0"). We
      instead write a sibling reserved publication temporary (left out of
      ``ls`` and ``find`` of both drivers), fsync it, then ``os.link`` it into
      place: the link publishes the fully-written inode in one step and fails
      with ``FileExistsError`` if the target already exists, preserving the
      create-if-not-exists contract.

    Per the `AtomicWriter` contract, backend-specific "already exists" signals
    are normalized to ``FileExistsError``: local raises ``errno EEXIST``;
    s3fs wraps the 412 as
    ``OSError(EINVAL)`` with a botocore ``ClientError`` cause (matched by
    `_is_precondition_failed`). Without this translation the control-plane
    claim layer never observes ``FileExistsError`` on S3, so ``ClaimConflictError``
    is never raised and concurrent pods crash at startup instead of converging
    (see ``ChunkManager.ensure_resolved_index``).
    """

    def __init__(self, fs: Any) -> None:
        self._fs = fs

    def write_atomic(self, uri: StorageUri, data: bytes) -> None:
        path = self._to_path(uri)
        if self._is_local():
            self._write_atomic_local(path, str(uri), data)
            return
        # s3fs sends the condition only in `commit`: the one-shot PutObject or
        # CompleteMultipartUpload. Multipart initiation and part uploads are unconditional,
        # so a 409 counts as a refusal only once `commit` has started.
        committing = False
        opened = False
        fh: Any = None

        def discard() -> None:
            # Abort the unfinished upload and mark the file closed, so no later close commits it.
            with contextlib.suppress(Exception):
                fh.discard()
            with contextlib.suppress(Exception):
                fh.closed = True

        try:
            with self._fs.open(path, "xb") as fh:
                opened = True
                commit = getattr(fh, "commit", None)
                if commit is not None:

                    def conditional_commit() -> Any:
                        nonlocal committing
                        committing = True
                        return commit()

                    fh.commit = conditional_commit
                try:
                    fh.write(data)
                except BaseException:
                    # Before the `with` exit: its close would commit the bytes written so far.
                    discard()
                    raise
        except FileExistsError:
            if opened:
                # A refused commit in close leaves the multipart upload open: abort it.
                discard()
            raise
        except Exception as exc:
            if opened:
                # The final upload or the commit failed in close: abort what is left.
                discard()
            conflict_refuses = committing or not opened
            if getattr(exc, "errno", None) == errno.EEXIST or _is_precondition_failed(
                exc, conflict_refuses=conflict_refuses
            ):
                raise FileExistsError(str(uri)) from exc
            raise

    def replace_atomic(self, uri: StorageUri, data: bytes) -> None:
        """Atomic overwrite-or-create (see `AtomicWriter`).

        - Local filesystem: write a sibling reserved publication temporary
          (left out of ``ls`` and ``find`` of both drivers), fsync it, then
          ``os.replace`` it into place — the rename publishes the fully-written
          inode over the old one in a single step, so a concurrent reader sees
          the old or the new content, never a truncated file. A plain
          ``open(path, "w")`` would truncate in place and expose a 0-byte
          window (observed as ``ControlPlaneCorruptionError`` "Expecting
          value: ... char 0" when peer pods list runs during a meta write).
        - Remote object stores: a buffered ``"wb"`` write emits one whole-body
          ``PutObject`` on close, which the store publishes atomically.
        """
        path = self._to_path(uri)
        if self._is_local():
            directory = os.path.dirname(path) or "."
            fd, tmp = _create_publication_temp(directory)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, path)
            finally:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
            return
        with self._fs.open(path, "wb") as fh:
            fh.write(data)

    def _is_local(self) -> bool:
        proto = getattr(self._fs, "protocol", None)
        if isinstance(proto, (tuple, list)):
            return "file" in proto or "local" in proto
        return proto in ("file", "local")

    def _write_atomic_local(self, path: str, uri_str: str, data: bytes) -> None:
        """Content-atomic exclusive create for the local filesystem (see class docstring)."""
        directory = os.path.dirname(path) or "."
        fd, tmp = _create_publication_temp(directory)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            try:
                os.link(tmp, path)
            except FileExistsError as exc:
                raise FileExistsError(uri_str) from exc
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp)

    def _to_path(self, uri: StorageUri) -> str:
        """Convert StorageUri to fsspec-native path string."""
        if uri.protocol == "file":
            return uri.path
        return f"{uri.authority}{uri.path}"


class FsspecMultipartUploader:
    """Streaming upload for fsspec backends.

    Uses put_file which streams under the hood.
    """

    def __init__(self, fs: Any) -> None:
        self._fs = fs

    def upload(
        self,
        local_path: str,
        remote_uri: StorageUri,
        *,
        part_size: int = 64 * 1024 * 1024,
    ) -> None:
        remote_path = self._to_path(remote_uri)
        self._fs.put_file(local_path, remote_path)

    def _to_path(self, uri: StorageUri) -> str:
        """Convert StorageUri to fsspec-native path string."""
        if uri.protocol == "file":
            return uri.path
        return f"{uri.authority}{uri.path}"


class FsspecFilesystem:
    """Thin wrapper around an fsspec filesystem object implementing StorageFilesystem."""

    def __init__(
        self,
        binding: StorageBinding,
        *,
        atomic_writer: AtomicWriter | None = None,
        multipart_uploader: MultipartUploader | None = None,
    ) -> None:
        from firecube.core.filesystem.ops import _build_fsspec_filesystem

        self._binding = binding
        kwargs = _fsspec_kwargs_from_binding(binding)
        self._fs = _build_fsspec_filesystem(binding.identity.product_uri.protocol, kwargs)
        # Wire write-coordination helpers at construction time. Defaulting them
        # to the real implementations (rather than None) keeps the object fully
        # usable the instant it exists: capabilities() can never advertise a
        # capability the object cannot actually serve. The keyword args remain a
        # dependency-injection seam for tests/fakes.
        self._atomic_writer: AtomicWriter = (
            atomic_writer if atomic_writer is not None else FsspecAtomicWriter(self._fs)
        )
        self._multipart_uploader: MultipartUploader = (
            multipart_uploader
            if multipart_uploader is not None
            else FsspecMultipartUploader(self._fs)
        )

    def fsspec_instance(self) -> AbstractFileSystem:
        """Return the fsspec filesystem this adapter built, not a copy."""
        return self._fs

    def _to_path(self, uri: StorageUri) -> str:
        """Convert StorageUri to fsspec-native path string."""
        if uri.protocol == "file":
            return uri.path
        return f"{uri.authority}{uri.path}"

    def _from_path(self, path: str) -> StorageUri:
        if self._binding.identity.product_uri.protocol == "file":
            return StorageUri.from_local_path(Path("/" + path.lstrip("/")))
        authority = self._binding.identity.product_uri.authority
        assert authority is not None
        object_path = str(path)
        if object_path.startswith(f"{authority}/"):
            object_path = object_path[len(authority) + 1 :]
        return StorageUri(
            protocol=self._binding.identity.product_uri.protocol,
            authority=authority,
            path=object_path,
        )

    def open(self, uri: StorageUri, mode: str = "rb") -> Any:
        return self._fs.open(self._to_path(uri), mode)

    def read_bytes(self, uri: StorageUri) -> bytes:
        """Return the object's bytes from one plain GET (see `StorageFilesystem`).

        On s3 the read is one ``GetObject`` that consults no listing cache, so an object
        published after a cached listing is read. Elsewhere it is fsspec's ``cat_file``.

        Raises:
            FileNotFoundError: No object exists at ``uri``.
            OSError: The read failed.
        """
        # Never `open().read()`: on s3fs that range-cached fetch adds `If-Match` and fails
        # with a 412 when a concurrent writer changes the object mid-read. s3fs `cat_file`
        # asks a possibly cached `_size` first, which can miss a newly published object.
        if self._binding.identity.product_uri.protocol == "s3" and uri.protocol == "s3":
            bucket, key = self._s3_bucket_and_key(uri)
            data, _etag = self._get_object_with_etag(bucket, key)
            return data
        return self._fs.cat_file(self._to_path(uri))

    def hash_object(self, uri: StorageUri) -> tuple[int, str]:
        """Return the object's size and sha256 hex digest, read in blocks (see `StorageFilesystem`).

        On s3 the read is one plain ``GetObject`` whose body is consumed in blocks; it
        consults no listing cache. Elsewhere the file is opened and read in blocks.

        Raises:
            FileNotFoundError: No object exists at ``uri``.
            OSError: The read failed or ended early.
        """
        if self._binding.identity.product_uri.protocol == "s3" and uri.protocol == "s3":
            bucket, key = self._s3_bucket_and_key(uri)
            return self._hash_s3_object(bucket, key)
        digest = hashlib.sha256()
        size = 0
        with self._fs.open(self._to_path(uri), "rb") as fh:
            while block := fh.read(HASH_BLOCK_BYTES):
                digest.update(block)
                size += len(block)
        return size, digest.hexdigest()

    def _hash_s3_object(self, bucket: str, key: str) -> tuple[int, str]:
        """Stream one ``GetObject`` response through sha256; return the byte count and digest.

        A plain GET carries no ``If-Match``, so a concurrent writer cannot fail it with a 412.
        The body checks its own ``Content-Length`` when it ends.
        """
        from botocore.exceptions import BotoCoreError
        from fsspec.asyn import sync

        async def _hash() -> tuple[int, str]:
            response = await self._fs._call_s3(
                "get_object", Bucket=bucket, Key=key, **self._fs.req_kw
            )
            body = response["Body"]
            digest = hashlib.sha256()
            size = 0
            try:
                while block := await body.read(HASH_BLOCK_BYTES):
                    digest.update(block)
                    size += len(block)
            finally:
                body.close()
            return size, digest.hexdigest()

        try:
            # fsspec leaves ``sync`` unannotated, so its inferred return type is wrong.
            return cast("tuple[int, str]", sync(self._fs.loop, _hash))
        except BotoCoreError as exc:
            raise OSError(f"s3 get_object of s3://{bucket}/{key} failed: {exc}") from exc

    def exists(self, uri: StorageUri) -> bool:
        return self._fs.exists(self._to_path(uri))

    def ls(self, uri: StorageUri, detail: bool = False, refresh: bool = False) -> list:
        if self._binding.identity.product_uri.protocol == "s3" and uri.protocol == "s3":
            entries = self._s3_ls(self._to_path(uri), detail=detail, refresh=refresh)
        else:
            # Only forward the keyword when asked: every fsspec filesystem accepts it
            # (s3fs answers from a dircache otherwise), but a plain call stays as it was.
            kwargs = {"refresh": True} if refresh else {}
            entries = self._fs.ls(self._to_path(uri), detail=detail, **kwargs)
        return [entry for entry in entries if not _is_hidden_listing_entry(entry)]

    def _s3_ls(self, path: str, *, detail: bool, refresh: bool) -> list:
        """Answer as s3fs ``ls`` answers, without listing the parent of a path that holds no directory.

        s3fs looks for a file of that name in the whole parent listing, one request per 1,000
        siblings. This method asks for the first key that starts with the name.

        Raises:
            FileNotFoundError: No directory and no file exists at ``path``.
        """
        from fsspec.asyn import sync

        fs = self._fs
        name = fs._strip_protocol(path).rstrip("/")
        if "/" not in name:
            # The store root lists buckets and a bucket lists itself; s3fs lists no parent here.
            kwargs = {"refresh": True} if refresh else {}
            return fs.ls(path, detail=detail, **kwargs)
        files = sync(fs.loop, fs._lsdir, name, refresh)
        if not files:
            files = [
                entry
                for entry in self._s3_entries_beside(name, refresh=refresh)
                if entry["name"].rstrip("/") == name and entry["type"] != "directory"
            ]
            if not files:
                raise FileNotFoundError(name)
        return files if detail else sorted(entry["name"] for entry in files)

    def _s3_entries_beside(self, name: str, *, refresh: bool) -> list[dict[str, Any]]:
        """Return listing entries of the parent of ``name`` that include any file named ``name``.

        A cached parent listing answers when ``refresh`` is false, as in s3fs. Otherwise one
        delimiter listing of at most one key starting with ``name`` answers and fills no cache.
        A key sorts before every key it prefixes, so that one key is the file when it exists.
        With ``refresh`` the cached parent listing is dropped, since s3fs would have re-listed it.
        A store error answers no entry, as in s3fs.
        """
        from botocore.exceptions import ClientError
        from fsspec.asyn import sync
        from s3fs.errors import translate_boto_error

        fs = self._fs
        parent = fs._parent(name)
        if refresh:
            fs.dircache.pop(parent, None)
        else:
            with contextlib.suppress(KeyError):
                return fs.dircache[parent]
        # Not `split_path`: it cuts the key at "?versionId=", and s3fs compares the whole name.
        bucket, key = fs._find_bucket_key(name.lstrip("/"))

        async def _list() -> list[dict[str, Any]]:
            # One request, as s3fs `_iterdir` sends it but without the paginator, which keeps
            # requesting pages while a page holds directory prefixes only.
            await fs.set_session()
            s3 = await fs.get_s3(bucket)
            if fs.version_aware:
                method, contents_key = s3.list_object_versions, "Versions"
            else:
                method, contents_key = s3.list_objects_v2, "Contents"
            try:
                page = await method(
                    Bucket=bucket, Prefix=key, Delimiter="/", MaxKeys=1, **fs.req_kw
                )
            except ClientError as exc:
                translated = translate_boto_error(exc)
                if isinstance(translated, OSError):
                    return []
                raise translated from exc
            except OSError:
                return []
            entries: list[dict[str, Any]] = []
            for entry in page.get(contents_key, []):
                if not fs.version_aware or entry.get("IsLatest"):
                    entry["type"] = "file"
                    entry["size"] = entry["Size"]
                    fs._fill_info(entry, bucket, versions=False)
                    entries.append(entry)
            return entries

        # fsspec leaves ``sync`` unannotated, so its inferred return type is wrong.
        return cast("list[dict[str, Any]]", sync(fs.loop, _list))

    def isdir(self, uri: StorageUri) -> bool:
        return self._fs.isdir(self._to_path(uri))

    def makedirs(self, uri: StorageUri, exist_ok: bool = True) -> None:
        self._fs.makedirs(self._to_path(uri), exist_ok=exist_ok)

    def rm(self, uri: StorageUri, recursive: bool = False) -> None:
        self._fs.rm(self._to_path(uri), recursive=recursive)

    def put(self, src_uri: StorageUri, dst_uri: StorageUri) -> None:
        self._fs.put(self._to_path(src_uri), self._to_path(dst_uri))

    def multipart_upload(
        self,
        local_path: str,
        remote_path: str,
        *,
        part_size: int = 64 * 1024 * 1024,
    ) -> None:
        self._require_multipart_uploader().upload(
            local_path, StorageUri.parse(remote_path), part_size=part_size
        )

    def find(self, uri: StorageUri, *, hidden: bool = False) -> list[StorageUri]:
        """Return every object below ``uri``, reserved names only with ``hidden``."""
        return [
            self._from_path(path)
            for path in self._fs.find(self._to_path(uri))
            if hidden or not _is_hidden_path(str(path))
        ]

    def info(self, uri: StorageUri) -> dict:
        return self._fs.info(self._to_path(uri))

    def publish_atomic(self, dst_uri: StorageUri, write: Callable[[StorageUri], None]) -> None:
        publication.publish_atomic(dst_uri, write)

    def staged_uploads(self, prefix_uri: StorageUri) -> list[StagedUpload]:
        """Return the staging files below ``prefix_uri`` (see `StagedUploads`).

        An obstore writer of the same directory leaves them; this driver's listing shows them.

        Raises:
            NotImplementedError: The binding is not local, so it has no staging file.
        """
        return staging.staged_uploads(self._require_local(prefix_uri))

    def remove_staged_upload(self, upload: StagedUpload) -> None:
        """Remove the one staging file ``upload.uri`` (see `StagedUploads`).

        Raises:
            FileNotFoundError: No file exists at ``upload.uri``.
            NotImplementedError: The binding is not local, so it has no staging file.
            ValueError: ``upload`` names no staging file, or a file that is not regular.
        """
        self._require_local(upload.uri)
        staging.remove_staged_upload(upload)

    def _require_local(self, uri: StorageUri) -> StorageUri:
        """Return ``uri`` when it and the binding are local; raise `NotImplementedError` otherwise."""
        if self._binding.identity.product_uri.protocol != "file" or uri.protocol != "file":
            raise NotImplementedError(f"{uri.to_str()} has no local staging files")
        return uri

    def read_snapshot(self, uri: StorageUri) -> tuple[bytes, str]:
        """Return the object's bytes and their validator from one read (see `ConditionalWrite`).

        A local validator is the one ``conditional`` defines. An s3 validator is the
        ETag of one ``GetObject`` response, quotes included.

        Raises:
            FileNotFoundError: No object exists at ``uri``.
            ValueError: The binding is neither local nor s3, or ``uri`` is of another protocol.
            OSError: The store returned no ETag, or the request failed.
        """
        if self._conditional_protocol(uri) == "file":
            return conditional.read_snapshot(uri)
        bucket, key = self._s3_bucket_and_key(uri)
        data, etag = self._get_object_with_etag(bucket, key)
        return data, _require_etag(etag, uri)

    def create_if_absent(self, uri: StorageUri, data: bytes) -> str:
        """Create the object only when none exists, and return its validator.

        On s3 the write is one ``PutObject`` with ``If-None-Match: *``.

        Raises:
            FileExistsError: An object already exists at ``uri``.
            ValueError: The binding is neither local nor s3, or ``uri`` is of another protocol.
            OSError: The store returned no ETag, or the request failed.
        """
        if self._conditional_protocol(uri) == "file":
            return conditional.create_if_absent(uri, data)
        try:
            return self._conditional_put(uri, data, IfNoneMatch="*")
        except FileExistsError as exc:
            raise FileExistsError(uri.to_str()) from exc
        except OSError as exc:
            if _is_precondition_failed(exc):
                raise FileExistsError(uri.to_str()) from exc
            raise

    def compare_replace(self, uri: StorageUri, validator: str, data: bytes) -> str:
        """Replace the object only while its validator is ``validator``; return the new validator.

        On s3 the write is one ``PutObject`` with ``If-Match`` on the ETag without its quotes.

        Raises:
            PreconditionFailed: The object changed since ``validator`` was read, or is missing.
            ValueError: The binding is neither local nor s3, or ``uri`` is of another protocol.
            OSError: The store returned no ETag, or the request failed.
        """
        if self._conditional_protocol(uri) == "file":
            return conditional.compare_replace(uri, validator, data)
        try:
            return self._conditional_put(uri, data, IfMatch=unquoted_etag(validator))
        except OSError as exc:
            _raise_compare_refusal(exc, uri)
            raise

    def compare_delete(self, uri: StorageUri, validator: str) -> None:
        """Delete the local file only while its validator is ``validator`` (see `CompareDelete`).

        An s3 binding refuses, since Ceph RGW ignores ``If-Match`` on ``DeleteObject``.

        Raises:
            PreconditionFailed: The file changed since ``validator`` was read, or is missing.
            NotImplementedError: The binding is s3, where a delete cannot be made conditional.
            ValueError: The binding is neither local nor s3, or ``uri`` is of another protocol.
        """
        if self._conditional_protocol(uri) != "file":
            raise NotImplementedError(
                f"an s3 delete cannot be made conditional on every supported store, "
                f"so {uri.to_str()} cannot be compare-deleted"
            )
        conditional.compare_delete(uri, validator)

    def _conditional_protocol(self, uri: StorageUri) -> str:
        """Return ``"file"`` or ``"s3"``, the protocol of the binding that ``uri`` must share."""
        protocol = self._binding.identity.product_uri.protocol
        if protocol not in ("file", "s3") or uri.protocol != protocol:
            raise ValueError(
                f"conditional writes need a local or s3 binding and a URI of its protocol, "
                f"got a {protocol} binding and {uri.to_str()}"
            )
        return protocol

    def _conditional_put(self, uri: StorageUri, data: bytes, **condition: str) -> str:
        """Send one ``PutObject`` of ``data`` with ``condition``; return the response ETag."""
        bucket, key = self._s3_bucket_and_key(uri)
        try:
            response = self._call_s3_api(
                "put_object", Bucket=bucket, Key=key, Body=data, **condition, **self._fs.req_kw
            )
        finally:
            # s3fs caches listings; this write bypasses the paths that invalidate them.
            self._fs.invalidate_cache(self._to_path(uri))
        return _require_etag(response.get("ETag"), uri)

    def _get_object_with_etag(
        self,
        bucket: str,
        key: str,
        version_id: str | None = None,
        *,
        byte_range: str | None = None,
    ) -> tuple[bytes, str | None]:
        """Read one ``GetObject`` response whole; return its body and its ``ETag`` header.

        With ``version_id`` the request names that version; without it the current one.
        With ``byte_range``, an HTTP ``Range`` value, the response must be partial content.
        """
        from botocore.exceptions import BotoCoreError
        from fsspec.asyn import sync

        params: dict[str, str] = {} if version_id is None else {"VersionId": version_id}
        if byte_range is not None:
            params["Range"] = byte_range

        async def _get() -> tuple[bytes, str | None]:
            response = await self._fs._call_s3(
                "get_object", Bucket=bucket, Key=key, **params, **self._fs.req_kw
            )
            body = response["Body"]
            try:
                if version_id is not None:
                    answered = response.get("VersionId")
                    if answered != version_id:
                        raise OSError(
                            f"s3://{bucket}/{key}: the store answered for version {answered!r} "
                            f"when asked for {version_id!r}"
                        )
                if byte_range is not None and not response.get("ContentRange"):
                    # Without Content-Range the body is the whole object, not the range.
                    raise OSError(
                        f"s3://{bucket}/{key}: the store ignored the range {byte_range!r}"
                    )
                data = await body.read()
            finally:
                body.close()
            return data, response.get("ETag")

        try:
            # fsspec leaves ``sync`` unannotated, so its inferred return type is wrong.
            return cast("tuple[bytes, str | None]", sync(self._fs.loop, _get))
        except BotoCoreError as exc:
            raise OSError(f"s3 get_object failed: {exc}") from exc

    def bucket_versioning(self, uri: StorageUri) -> str:
        """Return ``"enabled"``, ``"suspended"`` or ``"absent"`` for the bucket of ``uri``.

        Raises:
            ValueError: The binding or ``uri`` is not s3, or the store reports an unknown state.
        """
        bucket, _key = self._s3_bucket_and_key(uri)
        response = self._call_s3_api("get_bucket_versioning", Bucket=bucket)
        status = response.get("Status")
        if not status:
            return "absent"
        if status not in _BUCKET_VERSIONING_STATES:
            raise ValueError(f"bucket {bucket!r} reports unknown versioning status {status!r}")
        return _BUCKET_VERSIONING_STATES[status]

    def list_versions(self, prefix_uri: StorageUri) -> list[ObjectVersion]:
        """List every version and delete marker below ``prefix_uri``, page by page.

        Entries keep the store's order within a page, versions before delete markers.

        Raises:
            ValueError: The binding or ``prefix_uri`` is not s3.
            OSError: A truncated page names no next markers, or repeats earlier ones.
        """
        bucket, key = self._s3_bucket_and_key(prefix_uri)
        params: dict[str, Any] = {
            "Bucket": bucket,
            "Prefix": f"{key}/" if key else "",
            "MaxKeys": LIST_VERSIONS_PAGE_SIZE,
        }
        entries: list[ObjectVersion] = []
        seen_markers: set[tuple[str, str]] = set()
        while True:
            page = self._call_s3_api("list_object_versions", **params)
            entries.extend(
                _listed_version(entry, is_delete_marker=False) for entry in page.get("Versions", [])
            )
            entries.extend(
                _listed_version(entry, is_delete_marker=True)
                for entry in page.get("DeleteMarkers", [])
            )
            if not page.get("IsTruncated"):
                return entries
            key_marker = page.get("NextKeyMarker")
            version_marker = page.get("NextVersionIdMarker")
            if not key_marker or not version_marker:
                raise OSError(
                    f"version listing of s3://{bucket}/{params['Prefix']} is truncated "
                    "without a next key and version marker; the listing is incomplete"
                )
            if (key_marker, version_marker) in seen_markers:
                raise OSError(
                    f"version listing of s3://{bucket}/{params['Prefix']} repeats the markers "
                    f"{key_marker!r}, {version_marker!r}; the listing is incomplete"
                )
            seen_markers.add((key_marker, version_marker))
            params["KeyMarker"] = key_marker
            params["VersionIdMarker"] = version_marker

    def head_version(self, uri: StorageUri, version_id: str) -> ObjectVersion | None:
        """Return version ``version_id`` of the object at ``uri``, or None when the store has none.

        The call sends ``VersionId`` in a ``head_object`` request. It never opens the object
        through s3fs ``open(version_id=)``, because the s3fs file sets ``IfMatch`` on its reads.

        Raises:
            ValueError: The binding or ``uri`` is not s3, or ``uri`` names no object.
            OSError: The store answers for a version other than ``version_id``, or the request fails.
        """
        bucket, key = self._s3_bucket_and_key(uri)
        if not key:
            raise ValueError(f"{uri} names a bucket, not an object")
        try:
            response = self._call_s3_api(
                "head_object", Bucket=bucket, Key=key, VersionId=version_id
            )
        except FileNotFoundError:
            return None
        except OSError as exc:
            headers = _delete_marker_headers(exc)
            if headers is None:
                raise
            answered = headers.get("x-amz-version-id")
            if answered != version_id:
                raise OSError(
                    f"s3://{bucket}/{key}: the store answered for delete marker {answered!r} "
                    f"when asked for {version_id!r}"
                ) from exc
            return ObjectVersion(
                key=key,
                version_id=version_id,
                is_latest=None,
                is_delete_marker=True,
                size=None,
                etag=None,
            )
        answered = response.get("VersionId")
        if answered != version_id:
            raise OSError(
                f"s3://{bucket}/{key}: the store answered for version {answered!r} "
                f"when asked for {version_id!r}"
            )
        size = response.get("ContentLength")
        return ObjectVersion(
            key=key,
            version_id=version_id,
            is_latest=None,
            is_delete_marker=bool(response.get("DeleteMarker", False)),
            size=None if size is None else int(size),
            etag=response.get("ETag"),
        )

    def read_version(
        self,
        uri: StorageUri,
        version_id: str,
        *,
        start: int | None = None,
        end: int | None = None,
    ) -> bytes:
        """Return the bytes of version ``version_id`` of the object at ``uri``.

        With ``start`` or ``end`` the one ``GetObject`` asks for that byte range; ``end`` is
        exclusive. The answered version is checked before the body is read.

        Raises:
            ValueError: The binding or ``uri`` is not s3, ``uri`` names no object, ``start``
                is negative, or ``end`` is not after ``start``.
            FileNotFoundError: The store has no such key or version.
            OSError: The store answers for a version other than ``version_id``, ignores the
                range, or the request fails, including a read of a delete marker on a store
                that refuses it.
        """
        byte_range = _range_header(start, end)
        bucket, key = self._s3_bucket_and_key(uri)
        if not key:
            raise ValueError(f"{uri} names a bucket, not an object")
        data, _etag = self._get_object_with_etag(bucket, key, version_id, byte_range=byte_range)
        return data

    def lifecycle(self, uri: StorageUri) -> dict[str, Any] | None:
        """Return ``{"Rules": [...]}`` for the bucket of ``uri``, ``{}`` without rules, None if denied.

        Raises:
            ValueError: The binding or ``uri`` is not s3.
        """
        bucket, _key = self._s3_bucket_and_key(uri)
        try:
            response = self._call_s3_api("get_bucket_lifecycle_configuration", Bucket=bucket)
        except PermissionError:
            return None
        except FileNotFoundError as exc:
            if _has_error_code(exc, "NoSuchLifecycleConfiguration"):
                return {}
            raise
        return {"Rules": _json_ready(response.get("Rules", []))}

    def _call_s3_api(self, method: str, **params: Any) -> dict[str, Any]:
        """Call an S3 API method; report a botocore transport failure as ``OSError``.

        s3fs leaves non-HTTP botocore exceptions unchanged, so a refused connection
        or a timeout would otherwise escape as a type callers do not catch.
        """
        from botocore.exceptions import BotoCoreError

        try:
            return self._fs.call_s3(method, **params)
        except BotoCoreError as exc:
            raise OSError(f"s3 {method} failed: {exc}") from exc

    def _s3_bucket_and_key(self, uri: StorageUri) -> tuple[str, str]:
        """Return the bucket and the object key of ``uri`` for an s3-bound filesystem."""
        if self._binding.identity.product_uri.protocol != "s3" or uri.protocol != "s3":
            raise ValueError(f"object versions need an s3 binding and an s3 URI, got {uri}")
        assert uri.authority is not None
        return uri.authority, uri.path.strip("/")

    @property
    def atomic_writer(self) -> AtomicWriter:
        return self._atomic_writer

    @property
    def claim_writer(self) -> AtomicWriter:
        return self._atomic_writer

    @property
    def multipart_uploader(self) -> MultipartUploader:
        return self._multipart_uploader

    def _require_multipart_uploader(self) -> MultipartUploader:
        return self._multipart_uploader

    def capabilities(self) -> set[type]:
        capabilities: set[type] = {Multipart, AtomicPublish}
        # The docs macro asks an instance that has no binding for the driver's own
        # capabilities; such an instance serves no product, so it adds none.
        binding = getattr(self, "_binding", None)
        protocol = None if binding is None else binding.identity.product_uri.protocol
        if protocol == "file":
            capabilities |= {ConditionalWrite, CompareDelete, StagedUploads}
        elif protocol == "s3":
            # Ceph RGW ignores If-Match on DeleteObject, so an s3 binding lacks CompareDelete.
            capabilities |= {ConditionalWrite, ObjectVersions}
        return capabilities

    @classmethod
    def from_binding(cls, binding: StorageBinding) -> FsspecFilesystem:
        return cls(binding)


def _fsspec_kwargs_from_binding(binding: StorageBinding) -> dict[str, Any]:
    if binding.identity.product_uri.protocol != "s3":
        return {}

    driver = binding.driver
    kwargs: dict[str, Any] = {}
    client_kwargs: dict[str, Any] = {}
    config_kwargs: dict[str, Any] = {}

    if driver.endpoint_url:
        client_kwargs["endpoint_url"] = driver.endpoint_url
    if driver.region:
        client_kwargs["region_name"] = driver.region
    if client_kwargs:
        kwargs["client_kwargs"] = client_kwargs

    addressing_style = "path" if driver.path_style else "virtual"
    config_kwargs.setdefault("s3", {})["addressing_style"] = addressing_style
    kwargs["config_kwargs"] = config_kwargs

    credentials = driver.credentials
    if driver.anonymous:
        kwargs["anon"] = True
        if credentials is not None and any(
            value is not None
            for value in (
                credentials.access_key,
                credentials.secret_key,
                credentials.session_token,
            )
        ):
            log.warning("S3 anonymous access requested; credentials dropped because anonymous wins")
        return kwargs

    if credentials is not None:
        if credentials.access_key is not None:
            kwargs["key"] = credentials.access_key
        if credentials.secret_key is not None:
            kwargs["secret"] = credentials.secret_key
        if credentials.session_token is not None:
            kwargs["token"] = credentials.session_token

    return kwargs
