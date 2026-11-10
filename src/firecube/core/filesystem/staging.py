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

"""Staging files of interrupted local writes, shared by both storage drivers.

obstore's local store writes an object ``<name>`` to the staging file
``<name>#<digits>`` beside it, then renames the staging file onto ``<name>``. A
writer killed in between leaves the staging file. obstore's own listing hides
that name, and its head and delete refuse it, so only a walk of the directory
finds it. The ``StagedUploads`` capability of a local target delegates here.
"""

from __future__ import annotations

import os
import posixpath
import re
import stat
from typing import Final

from firecube.core.filesystem.protocol import StagedUpload
from firecube.core.storage.uri import StorageUri

_STAGING_NAME: Final = re.compile(r"(?P<name>.+)#[0-9]+")
"""A staging file name: the object's name, ``#`` and the digits of the attempt."""


def staged_uploads(prefix_uri: StorageUri) -> list[StagedUpload]:
    """Return every staging file below the local directory ``prefix_uri``, sorted by path.

    The walk follows no symlink. A directory that does not exist holds none.
    """
    found: list[StagedUpload] = []
    pending = [prefix_uri.path.rstrip("/") or "/"]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as scan:
                entries = list(scan)
        except (FileNotFoundError, NotADirectoryError):
            continue
        for entry in entries:
            path = posixpath.join(directory, entry.name)
            if entry.is_dir(follow_symlinks=False):
                pending.append(path)
                continue
            match = _STAGING_NAME.fullmatch(entry.name)
            if match is not None and entry.is_file(follow_symlinks=False):
                found.append(
                    StagedUpload(
                        uri=StorageUri.from_local_path(path),
                        key=StorageUri.from_local_path(posixpath.join(directory, match["name"])),
                    )
                )
    return sorted(found, key=lambda upload: upload.uri.path)


def remove_staged_upload(upload: StagedUpload) -> None:
    """Unlink the one regular local file ``upload.uri``, which must be the staging file of ``upload.key``.

    Raises:
        FileNotFoundError: No file exists at ``upload.uri``.
        ValueError: ``upload`` names no staging file, or a file that is not regular.
    """
    path = upload.uri.path
    match = _STAGING_NAME.fullmatch(posixpath.basename(path))
    if (
        upload.uri.protocol != "file"
        or match is None
        or upload.key.protocol != "file"
        or upload.key.path != posixpath.join(posixpath.dirname(path), match["name"])
    ):
        raise ValueError(
            f"{upload.uri.to_str()} is not a local staging file of {upload.key.to_str()}"
        )
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise ValueError(f"{upload.uri.to_str()} is not a regular file")
    os.unlink(path)
