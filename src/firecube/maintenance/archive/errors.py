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

"""Define the archive errors, the admitted formats and the helpers that word a warning."""

from __future__ import annotations

from firecube.core.errors import FirecubeError, Message

_ARCHIVE_FORMATS = ("zip", "tensogram")


class ArchiveClaimError(FirecubeError):
    """The product's claims refuse the archive operation.

    Attributes:
        product: The logical product name.
        operation: The maintenance operation refused, `"archive_create"` or `"archive_restore"`.
    """

    def __init__(self, message: str, *, product: str, operation: str) -> None:
        self.product = product
        self.operation = operation
        super().__init__(message)


class ArchiveConversionError(FirecubeError):
    """The conversion between the store and the archive failed.

    The message is the original error's text, and the original error is the cause.

    Attributes:
        archive: The archive reference the run records.
    """

    def __init__(self, message: str, *, archive: str) -> None:
        self.archive = archive
        super().__init__(message)


class ArchiveRefusedError(FirecubeError):
    """The archive engine refuses an archive's base, its scope or its written bytes.

    An incremental archive refuses a base without a recorded archive, and a deleted key
    a backup chain restore refuses. A zip archive refuses bytes that differ from its inventory.
    """


class ArchiveRecordError(FirecubeError):
    """The call wrote the archive, but recording its run in the product's control plane failed.

    Attributes:
        archive: The location of the written archive.
        product_uri: The URI of the product whose control plane refused the record.
    """

    def __init__(self, message: str, *, archive: str, product_uri: str) -> None:
        self.archive = archive
        self.product_uri = product_uri
        super().__init__(message)


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)
