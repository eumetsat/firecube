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
    def __init__(self, writer: AtomicWriter, counts: dict[str, int]) -> None:
        self._writer = writer
        self._counts = counts

    def write_atomic(self, uri: StorageUri, data: bytes) -> None:
        self._counts["write_atomic"] = self._counts.get("write_atomic", 0) + 1
        self._writer.write_atomic(uri, data)

    def replace_atomic(self, uri: StorageUri, data: bytes) -> None:
        self._counts["replace_atomic"] = self._counts.get("replace_atomic", 0) + 1
        self._writer.replace_atomic(uri, data)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._writer, name)


class CountingFilesystem:
    """Thin pass-through wrapper that counts filesystem calls."""

    def __init__(self, fs: StorageFilesystemFull) -> None:
        self._fs: Any = fs
        self.counts: dict[str, int] = {"ls": 0, "exists": 0, "open": 0, "rm": 0}
        self._atomic_writer = None
        if hasattr(fs, "atomic_writer"):
            self.counts["write_atomic"] = 0
            self._atomic_writer = _CountingAtomicWriter(fs.atomic_writer, self.counts)

    def reset(self) -> None:
        for key in self.counts:
            self.counts[key] = 0

    def _bump(self, name: str) -> None:
        self.counts[name] = self.counts.get(name, 0) + 1

    def ls(self, uri: StorageUri, detail: bool = False, refresh: bool = False) -> list[Any]:
        self._bump("ls")
        return self._fs.ls(uri, detail=detail, refresh=refresh)

    def exists(self, uri: StorageUri) -> bool:
        self._bump("exists")
        return self._fs.exists(uri)

    def open(self, uri: StorageUri, mode: str = "rb") -> Any:
        self._bump("open")
        return self._fs.open(uri, mode)

    def read_bytes(self, uri: StorageUri) -> bytes:
        return self._fs.read_bytes(uri)

    def hash_object(self, uri: StorageUri) -> tuple[int, str]:
        return self._fs.hash_object(uri)

    def find(self, uri: StorageUri, *, hidden: bool = False) -> list[StorageUri]:
        return self._fs.find(uri, hidden=hidden)

    def isdir(self, uri: StorageUri) -> bool:
        return self._fs.isdir(uri)

    def rm(self, uri: StorageUri, recursive: bool = False) -> None:
        self._bump("rm")
        self._fs.rm(uri, recursive=recursive)

    def put(self, src_uri: StorageUri, dst_uri: StorageUri) -> None:
        self._fs.put(src_uri, dst_uri)

    def info(self, uri: StorageUri) -> dict[str, Any]:
        return self._fs.info(uri)

    def capabilities(self) -> set[type]:
        return self._fs.capabilities()

    def makedirs(self, uri: StorageUri, exist_ok: bool = True) -> None:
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
    """Driver calls by method name; ``paths`` holds each call as ``(method, path)``."""

    def __init__(self) -> None:
        super().__init__()
        self.paths: list[tuple[str, str]] = []

    def clear(self) -> None:
        super().clear()
        self.paths.clear()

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
    monkeypatch: pytest.MonkeyPatch, driver: type, writer: type
) -> RequestLog:
    """Count every call of ``driver`` and of its atomic ``writer`` class until the test ends."""
    log = RequestLog()
    lock = threading.Lock()

    def counted(cls: type, name: str) -> None:
        original = getattr(cls, name)

        @functools.wraps(original)
        def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
            with lock:
                log[name] += 1
                target = args[0] if args else next(iter(kwargs.values()), "")
                log.paths.append((name, str(getattr(target, "path", target))))
            return original(self, *args, **kwargs)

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
