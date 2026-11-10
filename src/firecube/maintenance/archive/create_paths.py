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

"""Refuse an archive path or a source the way the format's writer refuses it first."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from firecube.core.uris import is_remote_target, local_path_from_target

if TYPE_CHECKING:
    from firecube.core.product.open import Product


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
    keys: Iterable[str] | None,
) -> None:
    """Refuse the archive path and the source as the format's writer does first; read only.

    Mirrors the checks `zarr_to_zip` and `zarr_to_tgm` make before they write, in their order.
    The zip writer's check of each named key is not mirrored.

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
        if keys is None and session.exists(source_uri.join(MARKER_ENTRY)):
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
