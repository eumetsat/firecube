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

"""Admit an archive URI and refuse an archive path or a source as the format's writer does."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from firecube.core.storage.uri import StorageUri
from firecube.core.uris import is_remote_target, local_path_from_target
from firecube.maintenance.archive.errors import _ARCHIVE_FORMATS

if TYPE_CHECKING:
    from firecube.core.product.open import Product


_SUFFIX_FORMATS = ((".zip", "zip"), (".tgm", "tensogram"))


def resolve_archive_format(archive: str, format: str | None) -> str:
    """Return `format` in lower case, else the archive format its suffix names.

    A `format` overrides only a suffix that names no format. Case does not matter.

    Args:
        archive: The archive URI.
        format: An explicit format, `"zip"` or `"tensogram"`, in any case.

    Raises:
        ValueError: `format` is unknown or contradicts a `.zip` or `.tgm` suffix, or it is
            `None` and the suffix is neither.
    """
    given = format
    if format is not None:
        format = format.lower()
        if format not in _ARCHIVE_FORMATS:
            raise ValueError(f"format must be 'zip' or 'tensogram', not {given!r}")
    name = archive.rstrip("/").lower()
    named = next((fmt for suffix, fmt in _SUFFIX_FORMATS if name.endswith(suffix)), None)
    if format is None:
        if named is None:
            raise ValueError(f"Cannot infer the archive format from {archive!r}. Pass format=.")
        return named
    if named is not None and named != format:
        suffix = next(s for s, fmt in _SUFFIX_FORMATS if fmt == named)
        raise ValueError(
            f"{archive!r} names a {suffix} file, but format is {format!r}. "
            f"Name a file that matches format, or use format={named!r}."
        )
    return format


def local_archive_path(archive: str, *, must_exist: bool = False) -> str:
    """Return the local path a `file://` archive URI names; the URI is not normalised.

    Args:
        archive: The archive URI, as `--archive` takes it.
        must_exist: Refuse a path that is not an existing file.

    Raises:
        ValueError: `archive` is not a `file://` URI, it names a host, or it does not parse.
        FileNotFoundError: `must_exist` is set and no file exists at the path.
    """
    if not archive.startswith("file://"):
        raise ValueError(f"The archive must be a file:// URI, got {archive!r}.")
    # The sentence of the CLI's `--archive` admission (cli/_uri_policy.py).
    authority = archive[len("file://") :].split("/", 1)[0]
    if authority:
        raise ValueError(
            f"file:// URI must not name a host (got '{authority}'). Use file:///abs/path."
        )
    path = StorageUri.parse(archive).path
    if must_exist and not Path(path).is_file():
        raise FileNotFoundError(f"Archive not found: {archive}")
    return path


def _refuse_existing_archive(archive_path: str, *, archive_format: str, overwrite: bool) -> None:
    """Refuse an existing archive file without `overwrite`, in the text its format's writer uses.

    Mirrors the existence checks of `zarr_to_zip` and `zarr_to_tgm`.

    Raises:
        FileExistsError: A file exists at `archive_path` and `overwrite` is not set.
    """
    if overwrite or not local_path_from_target(archive_path).exists():
        return
    hint = ". Use overwrite=True to replace it." if archive_format == "tensogram" else ""
    raise FileExistsError(f"Target file already exists: {archive_path}{hint}")


def _admit_create_paths(
    product: Product,
    *,
    archive_path: str,
    archive_format: str,
    overwrite: bool,
) -> None:
    """Refuse the archive path and the source as the format's writer does first; read only.

    Mirrors the checks `zarr_to_zip` and `zarr_to_tgm` make before they write, in their order.

    Raises:
        ValueError: The archive path is remote, a directory or inside the source, or the
            source has no root `zarr.json` or holds the zip marker entry.
        FileExistsError: The archive file exists and `overwrite` is not set.
        OptionalExtraMissingError: A tensogram archive lacks the tensogram extras.
    """
    session = product.session
    source_uri = product.identity.product_uri
    if archive_format == "zip":
        from firecube.core.archive.zip.marker import MARKER_ENTRY

        if is_remote_target(archive_path):
            raise ValueError(f"Remote target not yet supported for zip output: {archive_path}")
        target_path = local_path_from_target(archive_path)
        if target_path.is_dir():
            raise ValueError(f"Target is a directory, expected a file path: {archive_path}")
        _refuse_existing_archive(archive_path, archive_format=archive_format, overwrite=overwrite)
        if not source_uri.is_remote():
            source_path = local_path_from_target(source_uri.to_str()).resolve()
            if target_path.resolve().is_relative_to(source_path):
                raise ValueError(f"Target must not be inside the source store: {archive_path}")
        if not session.exists(source_uri.join("zarr.json")):
            raise ValueError(f"No Zarr v3 root metadata found at {source_uri.to_str()}")
        if session.exists(source_uri.join(MARKER_ENTRY)):
            raise ValueError(f"Keys not in the product or reserved for the archive: {MARKER_ENTRY}")
        return
    from firecube.core.archive.tensogram._compat import require_tensogram

    require_tensogram("zarr_to_tgm")
    if is_remote_target(archive_path):
        raise ValueError(
            f"Remote target not yet supported for tgm output: {archive_path}. "
            "Write to a local path and upload separately."
        )
    _refuse_existing_archive(archive_path, archive_format=archive_format, overwrite=overwrite)
    # The tensogram writer opens the source's root group first; a missing store refuses here.
    session.zarr.open_group(source_uri, mode="r")
