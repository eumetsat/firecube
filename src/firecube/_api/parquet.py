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

"""The Parquet commands of an open product: validate its files and consolidate them.

Both commands need a product opened with format `parquet`. Neither modifies the product.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb

from firecube.core.errors import ConfigurationError, StorageError
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from firecube.core.filesystem import StorageFilesystem
    from firecube.core.product.open import Product

#: The codecs the DuckDB Parquet writer accepts for `COMPRESSION`, as DuckDB 1.5 lists them.
_PARQUET_CODECS = ("uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw")


@dataclass(frozen=True)
class ParquetFileIssue:
    """One Parquet file that failed the validity check.

    Attributes:
        path: The URI of the file.
        reason: Why the file is not a valid Parquet file.
    """

    path: str
    reason: str


@dataclass(frozen=True)
class ParquetValidation:
    """The result of `ProductParquet.validate`.

    Attributes:
        store_uri: The URI of the product store.
        exists: Whether the store exists.
        files_checked: The number of `.parquet` files found and checked.
        invalid_files: The files that failed the check, in listing order.
        duration_s: The wall-clock seconds the check took.
    """

    store_uri: str
    exists: bool
    files_checked: int
    invalid_files: tuple[ParquetFileIssue, ...]
    duration_s: float

    @property
    def is_valid(self) -> bool:
        """Whether the store exists, holds at least one file and every file is valid."""
        return self.exists and self.files_checked > 0 and not self.invalid_files


@dataclass(frozen=True)
class ParquetConsolidation:
    """The result of `ProductParquet.consolidate`.

    Attributes:
        source: The path or glob the files were read from.
        output: The absolute local path of the consolidated file.
        duration_s: The wall-clock seconds the write took.
    """

    source: str
    output: str
    duration_s: float


def _require_parquet(product: Product, method: str) -> None:
    """Refuse a product opened with another format than `parquet`.

    Raises:
        ConfigurationError: The product was not opened as `parquet`.
    """
    if product.identity.format != "parquet":
        raise ConfigurationError(
            f"{method} needs a product opened with format 'parquet'; "
            f"this product was opened with format {product.identity.format!r}."
        )


def _require_codec(codec: str) -> str:
    """Return `codec` in the spelling DuckDB takes, or refuse a codec outside `_PARQUET_CODECS`.

    Raises:
        ConfigurationError: `codec` is not a string or not a DuckDB Parquet codec.
    """
    if not isinstance(codec, str):
        raise ConfigurationError(
            f"codec must be a string naming a Parquet codec, not {type(codec).__name__}."
        )
    spelled = codec.lower()
    if spelled not in _PARQUET_CODECS:
        raise ConfigurationError(
            f"Unknown Parquet codec {codec!r}; use one of {', '.join(_PARQUET_CODECS)}."
        )
    return spelled


def _sql_string_body(value: str) -> str:
    """Return `value` with each `'` doubled, for use inside a SQL string literal."""
    return value.replace("'", "''")


def _list_parquet_files(fs: StorageFilesystem, root: StorageUri) -> list[StorageUri]:
    """List the `.parquet` files under `root`; a single file is its own listing."""
    if not root.path or root.path == "/":
        return []

    try:
        if fs.exists(root) and not fs.isdir(root):
            return [root]
    except Exception:
        pass

    try:
        candidates = fs.find(root)
    except Exception:
        candidates = []

    files = [p for p in candidates if isinstance(p, StorageUri) and p.path.endswith(".parquet")]
    if files:
        return sorted(set(files), key=lambda u: u.to_str())

    if root.path.endswith(".parquet"):
        return [root]

    return []


def _check_parquet_magic(fs: StorageFilesystem, path: StorageUri) -> tuple[bool, str]:
    """Check a Parquet file for the `PAR1` magic bytes, without DuckDB or PyArrow.

    The check reads the size from `fs.info(path)` and seeks to `size - 4`, so it works the
    same on the fsspec and obstore drivers.
    """
    try:
        size = int(fs.info(path).get("size") or 0)
    except Exception as exc:
        return False, f"Failed to stat: {exc}"

    if size < 8:
        return False, "File too small to be a Parquet"

    try:
        with fs.open(path, "rb") as handle:
            head = handle.read(4)
            handle.seek(size - 4)
            tail = handle.read(4)
    except Exception as exc:
        return False, f"Failed to open/read: {exc}"

    if head != b"PAR1":
        return False, "Missing PAR1 header"
    if tail != b"PAR1":
        return False, "Missing PAR1 footer"
    return True, ""


class ProductParquet:
    """The Parquet commands of one open product.

    Reach it as `product.parquet`; do not construct it yourself. After the block of
    `open_product` ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def validate(self) -> ParquetValidation:
        """Check the `PAR1` magic bytes at the head and tail of every `.parquet` file.

        The call reads the store and writes nothing. An invalid or missing store gives a
        result, not an error.

        Returns:
            The files checked and each file that failed.

        Raises:
            ConfigurationError: The product was not opened as `parquet`.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.parquet", format="parquet") as product:
                check = product.parquet.validate()
                print(check.is_valid, check.files_checked)
            ```
        """
        self._product._require_open()
        product = self._product
        _require_parquet(product, "parquet.validate")
        store_uri = product.identity.product_uri
        fs = product.session.fs()

        start = time.time()
        # Discovery treats any `.parquet` root as a file, so existence is checked first.
        exists = bool(fs.exists(store_uri))
        files = _list_parquet_files(fs, store_uri) if exists else []
        bad: list[ParquetFileIssue] = []
        for path in files:
            ok, reason = _check_parquet_magic(fs, path)
            if not ok:
                bad.append(ParquetFileIssue(path=path.to_str(), reason=reason))
        return ParquetValidation(
            store_uri=store_uri.to_str(),
            exists=exists,
            files_checked=len(files),
            invalid_files=tuple(bad),
            duration_s=time.time() - start,
        )

    def consolidate(
        self,
        *,
        output: StorageUri | str,
        codec: str = "zstd",
        report: Callable[[str], None] | None = None,
    ) -> ParquetConsolidation:
        """Merge every `.parquet` file of the product into one file, with DuckDB.

        The call refuses a codec outside the DuckDB Parquet codecs before it opens DuckDB.
        The product is not modified.

        Args:
            output: The `file://` URI of the consolidated file. A remote URI is refused.
            codec: One of `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` and
                `lz4_raw`, in any letter case.
            report: Receives the line that names the source and the output, before the write; `None` discards them.

        Returns:
            The source, the output path and the seconds the write took.

        Raises:
            ConfigurationError: The product was not opened as `parquet`, `codec` is not a string or is
                unknown, `output` is remote, or `output` is not a `file://` URI.
            ValueError: `output` is not a storage URI.
            StorageError: DuckDB failed to write the file.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.parquet", format="parquet") as product:
                result = product.parquet.consolidate(output="file:///data/out/MY_PRODUCT.parquet")
                print(result.output, result.duration_s)
            ```
        """
        self._product._require_open()
        product = self._product
        _require_parquet(product, "parquet.consolidate")
        sql_codec = _require_codec(codec)
        output_uri = output if isinstance(output, StorageUri) else StorageUri.parse(output)
        if output_uri.is_remote():
            raise ConfigurationError("Remote artifact output not yet supported")
        if output_uri.protocol != "file":
            raise ConfigurationError(
                f"parquet.consolidate writes to a file:// output, not {output_uri.protocol}://."
            )
        output_path = str(Path(output_uri.path).resolve())

        con = duckdb.connect()
        product.session.duckdb.apply(con, output_uri=output_path)

        source = product.identity.product_uri.to_str()
        if not source.endswith(".parquet") and not source.endswith("*"):
            source = f"{source.rstrip('/')}/*.parquet"

        if report is not None:
            report(f"Consolidating {source} -> {output_path} ...")
        start = time.time()
        try:
            con.execute(f"""
            COPY (SELECT * FROM '{_sql_string_body(source)}')
            TO '{_sql_string_body(output_path)}'
            (FORMAT 'parquet', COMPRESSION '{sql_codec}')
        """)
        except Exception as exc:
            raise StorageError(f"Consolidation failed: {exc}") from exc
        return ParquetConsolidation(
            source=source, output=output_path, duration_s=time.time() - start
        )
