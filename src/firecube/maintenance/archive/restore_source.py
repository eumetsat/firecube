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

"""Check a local archive for a restore and name the label the restore takes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from firecube.core.errors import (
    ConfigurationError,
    Message,
    Param,
    Placeholder,
    ProductLabelMismatchError,
)
from firecube.maintenance.archive.errors import (
    _ARCHIVE_FORMATS,
    ArchiveConversionError,
    _error_text,
)

if TYPE_CHECKING:
    from firecube.core.archive.zip.backup_chain import ChainBackup


@dataclass(frozen=True)
class ArchiveRestoreSource:
    """A local archive checked for `restore_archive`, and the product label it records.

    Attributes:
        archive_path: The absolute local path of the archive file.
        archive_format: `"zip"` or `"tensogram"`.
        product_label: The label the archive records, or `None` when it records none.
        label_stamp: The bytes of the zip archive's `.firecube/product.json` entry, or
            `None` when it holds none. A .tgm archive holds none.
        backup_chain: The checked backup chain of an incremental zip backup, the full
            backup first, or `None` for any other archive.
    """

    archive_path: str
    archive_format: str
    product_label: str | None
    label_stamp: bytes | None
    backup_chain: tuple[ChainBackup, ...] | None


def read_restore_source(
    *, archive: str, archive_path: str, archive_format: str
) -> ArchiveRestoreSource:
    """Check a local archive for `restore_archive` and read the product label it records.

    Reads only. The call checks a zip archive's marker, and an incremental backup's whole
    backup chain. A zip archive's `.firecube/product.json` entry names its label, else
    its agreeing run records do. A backup chain takes its full backup's label. A .tgm
    archive's control-plane message names its label.

    Args:
        archive: The archive reference the errors name.
        archive_path: The absolute local path of the archive file.
        archive_format: `"zip"` or `"tensogram"`.

    Returns:
        The checked archive and its label, `None` when it records none.

    Raises:
        ValueError: `archive_format` is unknown.
        BackupChainError: A zip marker is unreadable or malformed, or the backup chain of
            an incremental backup is broken or holds a backup with another label.
        ArchiveConversionError: The label stamp or the control-plane message is malformed,
            or the tensogram extras are missing.
        ProductLabelConflictError: A zip archive without a label stamp holds run records
            that name several labels.
    """
    if archive_format not in _ARCHIVE_FORMATS:
        raise ValueError(f"archive_format must be 'zip' or 'tensogram', not {archive_format!r}")
    # Call-time imports: callers and tests replace these functions on their modules.
    from firecube.core.archive.tensogram.restore import tgm_product_label
    from firecube.core.archive.zip.archive import zip_label_stamp, zip_product_label
    from firecube.core.archive.zip.backup_chain import (
        admit_marker,
        backup_chain_label,
        backup_chain_label_stamp,
        resolve_backup_chain,
    )
    from firecube.core.archive.zip.marker import MODE_INCREMENTAL

    # A present marker is checked, and an incremental backup with its whole backup chain,
    # so a refusal comes before the restore writes anything. An invalid marker never reads
    # as a full backup.
    marker = admit_marker(archive_path) if archive_format == "zip" else None
    backup_chain = None
    stamp = None
    try:
        if archive_format == "tensogram":
            label = tgm_product_label(archive_path)
        elif marker is not None and marker["mode"] == MODE_INCREMENTAL:
            backup_chain = tuple(resolve_backup_chain(archive_path))
            label = backup_chain_label(backup_chain)
            stamp = backup_chain_label_stamp(backup_chain)
        else:
            label = zip_product_label(archive_path)
            stamp = zip_label_stamp(archive_path)
    except (ImportError, ValueError) as exc:
        raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
    return ArchiveRestoreSource(
        archive_path=archive_path,
        archive_format=archive_format,
        product_label=label,
        label_stamp=stamp,
        backup_chain=backup_chain,
    )


def restore_label(source: ArchiveRestoreSource, product_name: str | None, *, archive: str) -> str:
    """Return the label a restore of `source` takes: the archive's, else `product_name`.

    Args:
        source: The archive as `read_restore_source` read it.
        product_name: The label the caller gives, or `None`.
        archive: The archive reference the errors name.

    Raises:
        ConfigurationError: `product_name` is empty, or both it and the archive's label are absent.
        ProductLabelMismatchError: `product_name` differs from the label the archive records.
    """
    if product_name == "":
        raise ConfigurationError(Message("{name} must not be empty.", name=Param("product_name")))
    recorded = source.product_label
    if recorded is None:
        if product_name is None:
            raise ConfigurationError(
                Message(
                    "The archive {archive} records no product label. "
                    "Name the restored product with {name}.",
                    archive=archive,
                    name=Param("product_name", Placeholder("<label>")),
                )
            )
        return product_name
    if product_name is not None and product_name != recorded:
        raise ProductLabelMismatchError(
            Message(
                "Product label {given!r} is refused: the archive {archive} records the "
                "label {product!r}.",
                given=product_name,
                archive=archive,
                product=recorded,
            ),
            given=product_name,
            recorded=recorded,
        )
    return recorded
