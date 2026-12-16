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

import os
import posixpath
import re
import shutil
import stat
import tempfile
import time
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from firecube.core.duckdb.connection import open_locked_connection
from firecube.core.errors import ConfigurationError, StorageError
from firecube.core.filesystem.publication import publication_temp_name
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from firecube.core.filesystem import StorageFilesystem
    from firecube.core.product.open import Product

#: The codecs the DuckDB Parquet writer accepts for `COMPRESSION`, as DuckDB 2.0 lists them.
_PARQUET_CODECS = ("uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw")

#: The footer key that marks a file as written by `consolidate`; its presence alone decides.
_STAMP_KEY = "firecube.consolidation"
#: The version of the stamp, the value under `_STAMP_KEY`.
_STAMP_VALUE = "1"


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
        source: The URI of the product the files were read from.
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


def _is_one_file(fs: StorageFilesystem, uri: StorageUri) -> bool:
    """Return whether the storage says `uri` exists and is not a directory.

    Raises:
        StorageError: The storage failed to answer.
    """
    try:
        return bool(fs.exists(uri)) and not fs.isdir(uri)
    except Exception as exc:
        raise StorageError(f"Cannot check whether {uri.to_str()} is a file: {exc}") from exc


def _glob_matches(fs: StorageFilesystem, uri: StorageUri) -> list[str]:
    """Return the files beside `uri` whose names match its last component.

    Raises:
        StorageError: The listing failed.
    """
    parent, pattern = uri.parent(), posixpath.basename(uri.path)
    try:
        found = fs.find(parent)
    except Exception as exc:
        raise StorageError(f"Cannot list {parent.to_str()}: {exc}") from exc
    return sorted(
        match.to_str()
        for match in found
        if match.parent() == parent and fnmatchcase(posixpath.basename(match.path), pattern)
    )


@dataclass(frozen=True)
class _ConsolidationSource:
    """What the query of a consolidation reads, and what its connection may read.

    Attributes:
        read: The `read_parquet` argument: the product's file, its glob, or a list of files.
        directories: The allowed directories, in the text form of `read`.
        paths: The allowed paths, in the text form of `read`.
        linked: Whether `read` holds local files that the query reads through plain-named links.
    """

    read: str | list[str]
    directories: list[str]
    paths: list[str]
    linked: bool = False


def _consolidation_source(product: Product, output: Path) -> _ConsolidationSource:
    """Return what a consolidation of `product` into `output` reads.

    A single file and a glob are read as named. A directory or prefix is read as the sorted
    list of its `.parquet` files, without the control plane and without an earlier output at
    `output`. A local file is listed by its native path, because DuckDB takes a `file://` URI
    literally. DuckDB expands every entry as a glob, so a remote entry is a glob that matches
    only its file. A remote product cannot hold `output`, which is local.

    Raises:
        StorageError: The directory or prefix holds no `.parquet` file, or the footer of the
            file at `output` cannot be read.
        ConfigurationError: The path of a remote product holds `*`, `?` or `[`, or the
            product lists an unstamped file at `output`.
    """
    fs = product.session.fs()
    uri = product.identity.product_uri
    text = uri.to_str()
    if text.endswith("*"):
        return _ConsolidationSource(text, [], [text, *_glob_matches(fs, uri)])
    if _is_one_file(fs, uri):
        return _ConsolidationSource(text, [], [text])

    local = uri.protocol == "file"
    control = f"{product.identity.control_root_uri.path.rstrip('/')}/"
    files: list[str] = []
    for found in _list_parquet_files(fs, uri):
        if found.path.startswith(control):
            continue
        if local and _is_output(found.path, output):
            _require_earlier_output(fs, found, output)
            continue
        files.append(found.path if local else found.to_str())
    if not files:
        raise StorageError(f"Consolidation failed: no .parquet file under {text}.")
    directory = f"{(uri.path if local else text).rstrip('/')}/"
    if local:
        return _ConsolidationSource(files, [directory], [], linked=True)
    # DuckDB checks the text of a glob before its matches. An escaped product name is not the
    # allowed directory's text, and allowing that text would admit a sibling of that name.
    if _literal_glob(directory) != directory:
        raise ConfigurationError(
            f"parquet.consolidate cannot read {text}: the path of a remote product must not "
            "hold *, ? or [."
        )
    return _ConsolidationSource([_literal_glob(file) for file in files], [directory], [])


def _is_output(path: str, output: Path) -> bool:
    """Return whether `path` is `output`: the same name in the same directory, or a link to it."""
    name = Path(path)
    if name.name == output.name and Path(os.path.realpath(name.parent)) == output.parent:
        return True
    return os.path.realpath(name) == str(output)


def _require_earlier_output(fs: StorageFilesystem, found: StorageUri, output: Path) -> None:
    """Refuse `found`, a product file at `output`, unless its footer carries `_STAMP_KEY`.

    Raises:
        ConfigurationError: The footer has no stamp, so `found` is a part of the product.
        StorageError: The footer of `found` cannot be read.
    """
    try:
        with fs.open(found, "rb") as handle:
            metadata = pq.read_metadata(handle).metadata or {}
    except Exception as exc:
        raise StorageError(
            f"Cannot tell whether {found.path} is an earlier consolidation output: {exc}"
        ) from exc
    if _STAMP_KEY.encode() not in metadata:
        raise ConfigurationError(
            f"parquet.consolidate refuses the output {output}: {found.path} is a part of the "
            "product, not an earlier consolidation output. Choose another output."
        )


def _literal_glob(path: str) -> str:
    """Return `path` as a DuckDB glob that matches only `path`: each `*`, `?` and `[` becomes a one-character set."""
    return re.sub(r"([*?\[])", r"[\1]", path)


def _link_inputs(files: Sequence[str], directory: Path) -> list[str]:
    """Link each file under a plain name in `directory`, in order, and return the links.

    DuckDB expands a glob character in a path and then falls back to the literal name, so a
    listed name could reach another file. A link name holds no glob character. DuckDB resolves
    a link before its allow-list check, so the file it opens must lie inside the product.

    Raises:
        StorageError: The directory or a link cannot be created.
    """
    links: list[str] = []
    try:
        directory.mkdir()
        for index, file in enumerate(files):
            link = directory / f"f{index:06d}.parquet"
            link.symlink_to(file)
            links.append(str(link))
    except OSError as exc:
        raise StorageError(
            f"Consolidation failed: cannot link the inputs in {directory}: {exc}"
        ) from exc
    return links


def _keep_mode(output: Path, staged: Path) -> None:
    """Give `staged` the permission bits of `output` when `output` is a regular file."""
    try:
        found = os.lstat(output)
    except FileNotFoundError:
        return
    if stat.S_ISREG(found.st_mode):
        os.chmod(staged, stat.S_IMODE(found.st_mode) & 0o777)


def _remove_tree(path: Path) -> str | None:
    """Remove the directory tree `path`; return `None`, or a line that names it if it is still there."""
    errors: list[str] = []

    def note(_func: object, name: str, exc: BaseException) -> None:
        # `rmtree` sets `filename` on the error, which hides a message given without errno.
        reason = getattr(exc, "strerror", None) or (exc.args[0] if exc.args else exc)
        errors.append(f"{reason}" if Path(name) == path else f"{name}: {reason}")

    shutil.rmtree(path, onexc=note)
    if not os.path.lexists(path):
        return None
    return f"{path} ({errors[0] if errors else 'not removed'})"


def _remove_trees(paths: Sequence[Path]) -> list[str]:
    """Remove each directory tree, and return one line for each tree that is still there."""
    return [line for line in map(_remove_tree, paths) if line is not None]


def _list_parquet_files(fs: StorageFilesystem, root: StorageUri) -> list[StorageUri]:
    """List the `.parquet` files under `root`, sorted; a root that is not a directory is its own listing.

    A local root `/` lists nothing, so the call never walks the whole host. A bucket root is listed.

    Raises:
        StorageError: The storage failed to answer the directory check or the listing.
    """
    if root.path == "/" and not root.is_remote():
        return []

    if _is_one_file(fs, root):
        return [root]

    try:
        candidates = fs.find(root)
    except Exception as exc:
        raise StorageError(f"Cannot list {root.to_str()}: {exc}") from exc

    files = {p for p in candidates if isinstance(p, StorageUri) and p.path.endswith(".parquet")}
    return sorted(files, key=lambda u: u.to_str())


def _check_parquet_file(fs: StorageFilesystem, path: StorageUri) -> tuple[bool, str]:
    """Check the `PAR1` magic bytes of a Parquet file, then parse its footer with PyArrow.

    A file that fails the magic check gets that reason. A file whose footer does not parse
    gets PyArrow's error text. The size comes from `fs.info(path)`.
    """
    try:
        size = int(fs.info(path).get("size") or 0)
    except Exception as exc:
        return False, f"Failed to stat: {exc}"

    if size < 8:
        return False, "File too small to be a Parquet"

    try:
        handle = fs.open(path, "rb")
    except Exception as exc:
        return False, f"Failed to open/read: {exc}"
    with handle:
        try:
            head = handle.read(4)
            handle.seek(size - 4)
            tail = handle.read(4)
        except Exception as exc:
            return False, f"Failed to open/read: {exc}"
        if head != b"PAR1":
            return False, "Missing PAR1 header"
        if tail != b"PAR1":
            return False, "Missing PAR1 footer"
        try:
            handle.seek(0)
            pq.read_metadata(handle)
        except Exception as exc:
            return False, f"Footer does not parse: {exc}"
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
        """Check the `PAR1` magic bytes and parse the footer of every `.parquet` file.

        The call reads the store and writes nothing. A missing store or an invalid file gives a
        result, not an error. The reason of a file whose footer does not parse is PyArrow's.
        A root that is not a directory is one file; a directory is listed recursively.

        Cost per file, until a ranged reader exists: one footer read on a local path, a read
        with read-ahead under the fsspec driver, and a read of the whole object under obstore.

        Returns:
            The files checked and each file that failed.

        Raises:
            ConfigurationError: The product was not opened as `parquet`.
            StorageError: The storage failed to answer the existence check, the directory
                check or the listing.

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
        try:
            exists = bool(fs.exists(store_uri))
        except Exception as exc:
            raise StorageError(f"Cannot check whether {store_uri.to_str()} exists: {exc}") from exc
        files = _list_parquet_files(fs, store_uri) if exists else []
        bad: list[ParquetFileIssue] = []
        for path in files:
            ok, reason = _check_parquet_file(fs, path)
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
        It reads every `.parquet` file below a product directory or prefix, in sorted order,
        except the control plane and an earlier output. A single file or a glob is read as named.
        The product is not modified.

        The output carries the footer key `firecube.consolidation`. A product directory or prefix
        skips a file at the output path when it carries that key and refuses it when it does not.
        A single-file or `*` target skips this check.

        The DuckDB connection is locked down: it may reach only the product and a new staging
        directory beside the output. The query writes into the staging directory.
        The finished file then replaces the output, a link there included, and keeps the
        permission bits of an existing regular file. The staging directory is removed, and
        the connection is closed before the call returns. The parent directory of the output
        is created when it is missing.

        Args:
            output: The `file://` URI of the consolidated file. A remote URI is refused.
            codec: One of `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` and
                `lz4_raw`, in any letter case.
            report: Receives the line that names the source and the output, before the write; `None` discards them.

        Returns:
            The source, the output path and the seconds the write took.

        Raises:
            ConfigurationError: The product was not opened as `parquet`, `codec` is not a string or is
                unknown, `output` is remote, `output` is not a `file://` URI, the product is
                remote and the storage driver is obstore, the path of a remote product holds
                `*`, `?` or `[`, the product is a directory or prefix and `output` is a
                product file without the key `firecube.consolidation`, or DuckDB refuses a setting.
            ValueError: `output` is not a storage URI.
            StorageError: The product holds no `.parquet` file, the footer of a product file at
                `output` cannot be read, the write failed, or the output was written but a
                directory the call created could not be removed.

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
        # The last name stays as given, so `os.replace` replaces a link there, not its target.
        named = Path(output_uri.path)
        output_path = named.parent.resolve() / named.name
        filesystem = product.session.duckdb.filesystem()
        source = product.identity.product_uri.to_str()
        read = _consolidation_source(product, output_path)

        if report is not None:
            report(f"Consolidating {source} -> {output_path} ...")
        created: list[Path] = [Path(tempfile.mkdtemp(prefix="firecube-duckdb-"))]
        try:
            try:
                output_path.parent.mkdir(parents=True, exist_ok=True)
                created.append(
                    Path(tempfile.mkdtemp(prefix=".firecube-consolidate-", dir=output_path.parent))
                )
            except OSError as exc:
                raise StorageError(
                    f"Consolidation failed: cannot prepare {output_path.parent}: {exc}"
                ) from exc
            entries = read.read
            if read.linked:
                entries = _link_inputs(list(read.read), created[0] / "inputs")
            staged = created[1] / publication_temp_name()
            connection = open_locked_connection(
                scratch=created[0],
                allowed_directories=[*read.directories, f"{created[1]}/"],
                allowed_paths=read.paths,
                filesystem=filesystem,
            )
            with closing(connection) as con:
                start = time.time()
                try:
                    con.execute(
                        "COPY (SELECT * FROM read_parquet(?)) TO ? "
                        "(FORMAT parquet, COMPRESSION ?, KV_METADATA ?)",
                        [entries, str(staged), sql_codec, {_STAMP_KEY: _STAMP_VALUE}],
                    )
                except Exception as exc:
                    raise StorageError(f"Consolidation failed: {exc}") from exc
                duration_s = time.time() - start
            try:
                _keep_mode(output_path, staged)
                os.replace(staged, output_path)
            except OSError as exc:
                raise StorageError(
                    f"Consolidation failed: cannot replace {output_path}: {exc}"
                ) from exc
        except BaseException as exc:
            left = _remove_trees(created)
            if left:
                exc.add_note(f"Directories left behind: {'; '.join(left)}")
            raise
        left = _remove_trees(created)
        if left:
            raise StorageError(
                f"Consolidation wrote {output_path}, but could not remove the directories "
                f"{'; '.join(left)}. Remove them by hand."
            )
        return ParquetConsolidation(source=source, output=str(output_path), duration_s=duration_s)
