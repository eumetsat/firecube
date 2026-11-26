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

"""Counting filesystem wrapper used by resume-guard tests."""

from __future__ import annotations

import functools
import io
import re
import threading
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs
from xml.etree import ElementTree

import pytest
from moto.moto_server.werkzeug_app import DomainDispatcherApplication, create_backend_app
from moto.server import ThreadedMotoServer
from werkzeug.serving import make_server

from firecube.core.controlplane.manager import ChunkManager
from firecube.core.credentials import Credentials
from firecube.core.filesystem import create_filesystem
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.core.filesystem.protocol import AtomicWriter, StorageFilesystemFull
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.storage import make_test_binding


class _CountingAtomicWriter:
    def __init__(self, writer: AtomicWriter, counts: dict[str, int], lock: threading.Lock) -> None:
        self._writer = writer
        self._counts = counts
        self._lock = lock

    def write_atomic(self, uri: StorageUri, data: bytes) -> None:
        with self._lock:
            self._counts["write_atomic"] = self._counts.get("write_atomic", 0) + 1
        self._writer.write_atomic(uri, data)

    def replace_atomic(self, uri: StorageUri, data: bytes) -> None:
        with self._lock:
            self._counts["replace_atomic"] = self._counts.get("replace_atomic", 0) + 1
        self._writer.replace_atomic(uri, data)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._writer, name)


def _listed_names(entries: Any) -> list[str]:
    """The names of one ``ls`` or ``find`` result: a path string, a ``detail`` entry or a URI."""
    return [
        str(entry["name"] if isinstance(entry, dict) else getattr(entry, "path", entry))
        for entry in entries
    ]


class CountingFilesystem:
    """Thin pass-through wrapper that counts filesystem calls.

    ``counts`` holds the calls by method name; a method not yet called has no key.
    ``listed`` holds, for each ``ls`` and ``find`` call in order, ``(method, names)`` with the
    names that call returned, so ``len(names)`` is the size of the listing.
    """

    def __init__(self, fs: StorageFilesystemFull) -> None:
        self._fs: Any = fs
        self.counts: dict[str, int] = {"ls": 0, "exists": 0, "open": 0, "rm": 0}
        self.listed: list[tuple[str, list[str]]] = []
        # One lock guards every counter and the listed names; it is never held across filesystem I/O.
        self._lock = threading.Lock()
        self._atomic_writer = None
        if hasattr(fs, "atomic_writer"):
            self.counts["write_atomic"] = 0
            self._atomic_writer = _CountingAtomicWriter(fs.atomic_writer, self.counts, self._lock)

    def reset(self) -> None:
        with self._lock:
            for key in self.counts:
                self.counts[key] = 0
            self.listed.clear()

    def _bump(self, name: str) -> None:
        with self._lock:
            self.counts[name] = self.counts.get(name, 0) + 1

    def _record_listing(self, method: str, entries: Any) -> None:
        names = _listed_names(entries)
        with self._lock:
            self.listed.append((method, names))

    def ls(self, uri: StorageUri, detail: bool = False, refresh: bool = False) -> list[Any]:
        self._bump("ls")
        entries = self._fs.ls(uri, detail=detail, refresh=refresh)
        self._record_listing("ls", entries)
        return entries

    def exists(self, uri: StorageUri) -> bool:
        self._bump("exists")
        return self._fs.exists(uri)

    def open(self, uri: StorageUri, mode: str = "rb") -> Any:
        self._bump("open")
        return self._fs.open(uri, mode)

    def read_bytes(self, uri: StorageUri) -> bytes:
        self._bump("read_bytes")
        return self._fs.read_bytes(uri)

    def hash_object(self, uri: StorageUri) -> tuple[int, str]:
        self._bump("hash_object")
        return self._fs.hash_object(uri)

    def find(self, uri: StorageUri, *, hidden: bool = False) -> list[StorageUri]:
        self._bump("find")
        entries = self._fs.find(uri, hidden=hidden)
        self._record_listing("find", entries)
        return entries

    def isdir(self, uri: StorageUri) -> bool:
        self._bump("isdir")
        return self._fs.isdir(uri)

    def read_snapshot(self, uri: StorageUri) -> tuple[bytes, str]:
        self._bump("read_snapshot")
        return self._fs.read_snapshot(uri)

    def create_if_absent(self, uri: StorageUri, data: bytes) -> str:
        self._bump("create_if_absent")
        return self._fs.create_if_absent(uri, data)

    def compare_replace(self, uri: StorageUri, validator: str, data: bytes) -> str:
        self._bump("compare_replace")
        return self._fs.compare_replace(uri, validator, data)

    def compare_delete(self, uri: StorageUri, validator: str) -> None:
        self._bump("compare_delete")
        self._fs.compare_delete(uri, validator)

    def rm(self, uri: StorageUri, recursive: bool = False) -> None:
        self._bump("rm")
        self._fs.rm(uri, recursive=recursive)

    def put(self, src_uri: StorageUri, dst_uri: StorageUri) -> None:
        self._bump("put")
        self._fs.put(src_uri, dst_uri)

    def info(self, uri: StorageUri) -> dict[str, Any]:
        self._bump("info")
        return self._fs.info(uri)

    def capabilities(self) -> set[type]:
        return self._fs.capabilities()

    def makedirs(self, uri: StorageUri, exist_ok: bool = True) -> None:
        self._bump("makedirs")
        self._fs.makedirs(uri, exist_ok=exist_ok)

    def multipart_upload(
        self,
        local_path: str,
        remote_path: str,
        *,
        part_size: int = 64 * 1024 * 1024,
    ) -> None:
        self._fs.multipart_upload(local_path, remote_path, part_size=part_size)

    @property
    def atomic_writer(self) -> AtomicWriter:
        if self._atomic_writer is None:
            raise AttributeError("atomic_writer")
        return self._atomic_writer

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fs, name)


class RequestLog(Counter[str]):
    """Driver calls by method name; ``paths`` holds each call as ``(method, path)``.

    ``listed`` holds, for each ``ls`` and ``find`` call, ``(method, names)`` with the names the
    call returned, so ``len(names)`` is the size of the listing.
    """

    def __init__(self) -> None:
        super().__init__()
        self.paths: list[tuple[str, str]] = []
        self.listed: list[tuple[str, list[str]]] = []

    def clear(self) -> None:
        super().clear()
        self.paths.clear()
        self.listed.clear()

    def touching(self, pattern: str, *methods: str) -> int:
        """Count the calls, of ``methods`` when given, whose path matches the regex ``pattern``."""
        return sum(
            1
            for name, path in self.paths
            if re.search(pattern, path) and (not methods or name in methods)
        )


_DRIVER_METHODS = (
    *("open", "read_bytes", "hash_object", "exists", "ls", "isdir", "makedirs", "rm", "put"),
    *("find", "info", "read_snapshot", "create_if_absent", "compare_replace", "compare_delete"),
    "publish_atomic",
)


def count_driver_requests(
    monkeypatch: pytest.MonkeyPatch, driver: type, writer: type, *, root: Path | None = None
) -> RequestLog:
    """Count every call of ``driver`` and of its atomic ``writer`` class until the test ends.

    The patch is on the classes, so it sees every thread of the process. A claim that an earlier
    test of the same xdist worker acquired and never released keeps a heartbeat thread beating
    against that test's own store, and each beat is a call of the driver. With ``root`` given,
    a call counts only when its first argument is ``root`` or lies under it, so the log holds the
    calls on the store under test and no call on another test's store.
    """
    log = RequestLog()
    lock = threading.Lock()
    prefix = str(root.resolve()) if root is not None else None

    def counted(cls: type, name: str) -> None:
        original = getattr(cls, name)

        @functools.wraps(original)
        def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
            target = args[0] if args else next(iter(kwargs.values()), "")
            path = str(getattr(target, "path", target))
            ours = prefix is None or path == prefix or path.startswith(f"{prefix}/")
            if ours:
                with lock:
                    log[name] += 1
                    log.paths.append((name, path))
            result = original(self, *args, **kwargs)
            if ours and name in ("ls", "find"):
                with lock:
                    log.listed.append((name, _listed_names(result)))
            return result

        monkeypatch.setattr(cls, name, wrapper)

    for method in _DRIVER_METHODS:
        counted(driver, method)
    for method in ("write_atomic", "replace_atomic"):
        counted(writer, method)
    return log


def admission_requests(store: Path, label: str, driver: str = "fsspec") -> RequestLog:
    """Driver calls of one exclusive-maintenance admission on ``store``: no span replay, no write."""
    classes = {
        "fsspec": (FsspecFilesystem, FsspecAtomicWriter),
        "obstore": (ObstoreFilesystem, ObstoreAtomicWriter),
    }[driver]
    binding = make_test_binding(store.parent, product=store.name, driver=driver, label=label)  # type: ignore[arg-type]
    manager = ChunkManager(binding=binding, workspace=store.parent)
    with pytest.MonkeyPatch.context() as patch:
        requests = count_driver_requests(patch, *classes)
        try:
            with hold_exclusive_maintenance(manager, label, "admission-probe"):
                pass
        finally:
            manager.close()
    return requests


def make_counting_local_fs(tmp_path: Path) -> tuple[CountingFilesystem, StorageFilesystemFull]:
    root_uri = StorageUri.from_local_path(tmp_path)
    binding = StorageBinding(
        identity=ProductIdentity.from_uri(root_uri, "zarr", product_name="counting_fs"),
        driver=StorageDriverConfig(driver="fsspec"),
    )
    real_fs = create_filesystem(binding)
    return CountingFilesystem(real_fs), real_fs


class CountingMotoServer(ThreadedMotoServer):
    """A moto S3 server that logs every request as ``(operation, keys)``, for request counts.

    ``keys`` holds the object key, the ``prefix`` of a listing, or every key a batch delete
    names. ``operation`` is ``ListObjectsV2``, ``ListObjects``, ``HeadObject``, ``GetObject``,
    ``PutObject``, ``CopyObject``, ``DeleteObject``, ``DeleteObjects``, ``CreateMultipartUpload``,
    ``UploadPart``, ``CompleteMultipartUpload``, ``AbortMultipartUpload`` or ``ListParts``.
    Requests are served as before.
    """

    def __init__(self) -> None:
        super().__init__(ip_address="127.0.0.1", port=0, verbose=False)
        self.requests: list[tuple[str, tuple[str, ...]]] = []
        # One (prefix, delimiter, keys the response named) per listing; "" is no delimiter.
        self.listings: list[tuple[str, str, tuple[str, ...]]] = []
        self._lock = threading.Lock()

    def _server_entry(self) -> None:
        app = DomainDispatcherApplication(create_backend_app)

        def counted(environ: dict[str, Any], start_response: Any) -> Any:
            query = parse_qs(environ.get("QUERY_STRING", ""), keep_blank_values=True)
            method = environ["REQUEST_METHOD"]
            # PATH_INFO is already percent-decoded by the WSGI server.
            _bucket, _, key = environ["PATH_INFO"].lstrip("/").partition("/")
            keys = (key,)
            if method == "GET" and not key:
                keys = (query.get("prefix", [""])[0],)
                operation = "ListObjectsV2" if "list-type" in query else "ListObjects"
            elif method == "POST" and "delete" in query:
                body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
                environ["wsgi.input"] = io.BytesIO(body)
                keys = tuple(
                    next((k.text or "" for k in obj if k.tag.endswith("Key")), "")
                    for obj in ElementTree.fromstring(body)
                    if obj.tag.endswith("Object")
                ) or ("",)
                operation = "DeleteObjects"
            elif key:
                upload = "uploadId" in query
                operation = {
                    ("GET", False): "GetObject",
                    ("GET", True): "ListParts",
                    ("HEAD", False): "HeadObject",
                    ("DELETE", False): "DeleteObject",
                    ("DELETE", True): "AbortMultipartUpload",
                    ("POST", False): "CreateMultipartUpload",
                    ("POST", True): "CompleteMultipartUpload",
                    ("PUT", True): "UploadPart",
                    ("PUT", False): "PutObject",
                }.get((method, upload), f"Object{method}")
                if method == "PUT" and "HTTP_X_AMZ_COPY_SOURCE" in environ:
                    operation = "CopyObject"
            else:
                operation = f"Bucket{method}"
            with self._lock:
                self.requests.append((operation, keys))
            if operation.startswith("ListObjects"):
                body = b"".join(app(environ, start_response))
                named = tuple(m.decode() for m in re.findall(rb"<Key>([^<]*)</Key>", body))
                with self._lock:
                    self.listings.append((keys[0], query.get("delimiter", [""])[0], named))
                return [body]
            return app(environ, start_response)

        self._server = make_server(self._ip_address, self._port, counted, True)
        self._server_ready_event.set()
        self._server.serve_forever()

    def __enter__(self) -> CountingMotoServer:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    @property
    def endpoint(self) -> str:
        host, port = self.get_host_and_port()
        return f"http://{host}:{port}"

    def count(self, key_pattern: str = "", *operations: str) -> int:
        """Count the HTTP requests, of ``operations`` when given, with a key matching ``key_pattern``.

        A request counts once, however many of its keys match.
        """
        with self._lock:
            return sum(
                1
                for operation, keys in self.requests
                if any(re.search(key_pattern, key) for key in keys)
                and (not operations or operation in operations)
            )

    def clear(self) -> None:
        with self._lock:
            self.requests.clear()
            self.listings.clear()

    def binding(
        self, bucket: str, product: str, *, driver: str = "fsspec", label: str = "p"
    ) -> StorageBinding:
        """A binding of ``s3://bucket/product`` on this server with ``driver``."""
        uri = StorageUri(protocol="s3", authority=bucket, path=f"/{product}")
        config = StorageDriverConfig(
            driver=driver,  # type: ignore[arg-type]
            endpoint_url=self.endpoint,
            credentials=Credentials(access_key="testing", secret_key="testing"),
            region="us-east-1",
            path_style=True,
        )
        return StorageBinding(
            identity=ProductIdentity.from_uri(uri, "zarr", product_name=label), driver=config
        )
