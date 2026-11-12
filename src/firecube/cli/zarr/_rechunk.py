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

"""``firecube zarr rechunk``: copy a Zarr product into a new product in another layout."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

import click

from firecube.cli._shared_options import dry_run_flag
from firecube.cli._uri_policy import parse_and_validate_uri
from firecube.cli.zarr._common import (
    echo_json,
    echo_progress,
    echo_report,
    echo_warning,
    open_target,
    product_options,
)
from firecube.operations import (
    FULL_EXTENT,
    STORED,
    ArrayLayout,
    DtypeCodecs,
    Hours,
    KeyEncoding,
    LayoutProfile,
    LayoutRule,
    RechunkResult,
    rechunk_product,
)

_DEFAULT_MEMORY_BUDGET = "2GiB"
_DEFAULT_WORKERS = 4
_SIZE_UNITS = {
    "": 1,
    "b": 1,
    "kib": 1 << 10,
    "mib": 1 << 20,
    "gib": 1 << 30,
    "tib": 1 << 40,
    "kb": 10**3,
    "mb": 10**6,
    "gb": 10**9,
    "tb": 10**12,
}
_SIZE = re.compile(r"^\s*([0-9]+)\s*([A-Za-z]*)\s*$")
_FLAT_PROFILE = "options"


def _output_named_plan(plan: dict[str, Any]) -> dict[str, Any]:
    # The CLI names the new store "output"; the persisted plan keeps the library's "target unit".
    arrays = [
        {
            **array,
            "buffers": [
                {**buf, "name": buf["name"].replace("target unit", "output unit", 1)}
                if str(buf.get("name", "")).startswith("target unit")
                else buf
                for buf in array.get("buffers", [])
            ],
        }
        for array in plan.get("arrays", [])
    ]
    return {**plan, "arrays": arrays}


def _payload(result: RechunkResult) -> dict[str, Any]:
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "resumed_from": result.resumed_from,
        "output": result.target_uri,
        "product": result.product,
        "source_release": result.source_release,
        "source_snapshot": result.source_snapshot,
        "guarantee": result.guarantee,
        "layout_digest": result.layout_digest,
        "after_snapshot": result.after_snapshot,
        "completeness_record": result.completeness_record,
        "plan": _output_named_plan(result.plan.to_json()),
    }


def _memory_budget(value: str) -> int:
    match = _SIZE.match(value)
    unit = None if match is None else _SIZE_UNITS.get(match.group(2).lower())
    if match is None or unit is None or int(match.group(1)) < 1:
        raise click.BadParameter(
            f"expected a positive size such as 512MiB, 8GiB or 1000000, got {value!r}",
            param_hint="--memory-budget",
        )
    return int(match.group(1)) * unit


def _size(text: str, flag: str) -> int | Hours:
    value = text.strip().lower()
    if value in ("full", "-1"):
        return FULL_EXTENT
    if value.endswith("h") and value[:-1].isdigit() and int(value[:-1]) > 0:
        return Hours(int(value[:-1]))
    if value.isdigit() and int(value) > 0:
        return int(value)
    raise click.BadParameter(
        f"a size is a positive count, full (-1), or hours such as 24h; got {text!r}",
        param_hint=flag,
    )


def _sizes(value: str, flag: str) -> dict[str, int | Hours]:
    sizes: dict[str, int | Hours] = {}
    for item in value.split(","):
        name, sep, size = item.partition("=")
        name = name.strip()
        if not sep or not name:
            raise click.BadParameter(
                f"expected DIM=SIZE[,DIM=SIZE...], got {item!r}", param_hint=flag
            )
        if name in sizes:
            raise click.BadParameter(f"dimension {name!r} is given twice", param_hint=flag)
        sizes[name] = _size(size, flag)
    return sizes


def _codec_value(text: str) -> Any:
    lowered = text.lower()
    if lowered in ("true", "false"):
        return lowered == "true"
    if re.fullmatch(r"-?[0-9]+", text):
        return int(text)
    return text


def _codec(value: str) -> dict[str, Any]:
    name, _, options = value.partition(":")
    name = name.strip()
    if not name:
        raise click.BadParameter(
            f"expected NAME[:KEY=VALUE,...], got {value!r}", param_hint="--codec"
        )
    configuration: dict[str, Any] = {}
    for item in filter(None, (part.strip() for part in options.split(","))):
        key, sep, raw = item.partition("=")
        if not sep or not key:
            raise click.BadParameter(
                f"expected KEY=VALUE in {value!r}, got {item!r}", param_hint="--codec"
            )
        configuration[key.strip()] = _codec_value(raw.strip())
    return {"name": name, "configuration": configuration}


def _codecs(values: Sequence[str]) -> tuple[DtypeCodecs, ...]:
    chain: list[dict[str, Any]] = [{"name": "bytes", "configuration": {"endian": "little"}}]
    chain += [codec for codec in map(_codec, values) if codec["name"] != "bytes"]
    return (DtypeCodecs("*", tuple(chain)),)


def _key_encoding(value: str) -> KeyEncoding:
    name, _, separator = value.partition(":")
    defaults = {"default": "/", "v2": "."}
    if name not in defaults or separator not in ("", "/", "."):
        raise click.BadParameter(
            f"expected default, v2, default:SEP or v2:SEP with SEP / or ., got {value!r}",
            param_hint="--chunk-key-encoding",
        )
    return KeyEncoding(name, separator or defaults[name])


def _profile(
    *,
    chunks: str | None,
    shards: str | None,
    codecs: Sequence[str],
    chunk_key_encoding: str | None,
    zarr_format: int,
) -> LayoutProfile:
    shard_sizes: Any = STORED
    if shards is not None:
        shard_sizes = None if shards.strip().lower() == "none" else _sizes(shards, "--shards")
    layout = ArrayLayout(
        chunks=STORED if chunks is None else _sizes(chunks, "--chunks"),
        shards=shard_sizes,
        codecs=_codecs(codecs) if codecs else STORED,
        chunk_key_encoding=None
        if chunk_key_encoding is None
        else _key_encoding(chunk_key_encoding),
        zarr_format=zarr_format,
    )
    return LayoutProfile(_FLAT_PROFILE, (LayoutRule(layout, array="*"),))


@click.command(
    "rechunk",
    epilog="""\b
Examples:
  # show the copy plan, its memory and its scratch, and write nothing
  firecube zarr rechunk -t file:///data/products/MY_PRODUCT.zarr --output file:///data/products/MY_PRODUCT_SERIES.zarr --chunks time=720,lat=90,lon=90 --dry-run

\b
  # shard a product by 24 time steps of 1 by 1024 by 1024 chunks
  firecube zarr rechunk -t s3://my-bucket/old.zarr --output s3://my-bucket/new.zarr --chunks time=1,lat=1024,lon=1024 --shards time=24,lat=1024,lon=1024

\b
  # recompress with zstd, unsharded, with four writers in an 8 GiB budget
  firecube zarr rechunk -t file:///data/a.zarr --output file:///data/b.zarr --shards none --codec zstd:level=3 --workers 4 --memory-budget 8GiB

See also: firecube release create, firecube zarr compare, firecube adopt
""",
)
@product_options(tier="write")
@click.option(
    "--output",
    "output",
    required=True,
    help=(
        "URI of the new product (file:///abs/path or s3://bucket/key), on the storage of "
        "--target. It must not exist, unless it holds an unfinished rechunk to resume."
    ),
)
@click.option(
    "--chunks",
    "chunks",
    default=None,
    metavar="DIM=SIZE,...",
    help=(
        "Chunk size per dimension name for every array: a count, full (-1) for the whole "
        "extent, or hours such as 24h on a regular, described time axis. Omitted: each "
        "array keeps its chunks."
    ),
)
@click.option(
    "--shards",
    "shards",
    default=None,
    metavar="DIM=SIZE,...|none",
    help=(
        "Shard size per dimension name, each a multiple of its chunk, or none for "
        "unsharded arrays. Omitted: each array keeps its shards."
    ),
)
@click.option(
    "--codec",
    "codecs",
    multiple=True,
    metavar="NAME[:KEY=VALUE,...]",
    help=(
        "A codec after the little-endian bytes codec: zstd, blosc or crc32c, in the order "
        "given. Repeat for a chain; bytes alone stores raw. Omitted: each array keeps its codecs."
    ),
)
@click.option(
    "--chunk-key-encoding",
    "chunk_key_encoding",
    default=None,
    metavar="default|v2[:SEP]",
    help="The chunk key encoding of every array. Omitted: default with /.",
)
@click.option(
    "--zarr-format",
    "zarr_format",
    type=click.Choice(["2", "3"]),
    default="3",
    show_default=True,
    help=(
        "The format of the new product, 2 or 3. A v2 export has no shards. Its zstd needs "
        "level, such as zstd:level=3; checksum defaults to false. Its blosc needs cname, "
        "clevel, shuffle and blocksize; typesize is optional."
    ),
)
@click.option(
    "--memory-budget",
    "memory_budget",
    default=_DEFAULT_MEMORY_BUDGET,
    show_default=True,
    help=(
        "Bytes the plan lets all writers hold together, such as 512MiB or 8GiB: the encode "
        "buffers of the new product and one decoded source chunk per writer. A plan figure, not a "
        "memory ceiling: source-side read buffers of the store library are not included."
    ),
)
@click.option(
    "--workers",
    "workers",
    type=click.IntRange(min=1),
    default=_DEFAULT_WORKERS,
    show_default=True,
    help="Writer threads; each writes only its own shards or chunks of the new product.",
)
@click.option(
    "--product-name",
    "product_name",
    default=None,
    help="The new product's label. Omitted: the new product takes the source's label.",
)
@dry_run_flag
@click.pass_context
def rechunk(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    output: str,
    chunks: str | None,
    shards: str | None,
    codecs: tuple[str, ...],
    chunk_key_encoding: str | None,
    zarr_format: str,
    memory_budget: str,
    workers: int,
    product_name: str | None,
    dry_run: bool,
) -> None:
    """Copy a Zarr product into a new Zarr v2 or v3 product in another layout.

    Rewrites the chunks, shards, codecs or chunk key encoding of every array of the
    product at --target into a new product at --output, and never writes the source.
    The source must record its product label (run firecube adopt first) and be pinned,
    by its newest metadata snapshot with an inventory (snapshot take --inventory) or by
    a pinned release (release create --retain-versions). When both exist, the pin whose
    snapshot was taken last holds the source. A release is not needed. With a pinned
    release, the payload reads during the copy name the recorded version and the final
    comparison reads the live source. With a snapshot inventory, the source is hashed
    against it after the copy. A source that changed since its pin is refused: take a
    new snapshot with --inventory.

    The copy writes the chunks first, then every array and group document, the root
    last. It then compares the whole new product with the source bit for bit, checks
    the source against its pin, and writes a completeness record last. A check that
    fails writes no record and exits 1, and such a product is refused as a source. An
    interrupted copy resumes when the same command runs again; an --output that holds
    anything else is refused. --dry-run prints the plan and writes nothing. With
    --format json the progress lines go to stderr.
    """
    source_uri = parse_and_validate_uri(target, param_hint="--target")
    output_uri = parse_and_validate_uri(output, param_hint="--output")
    layout = _profile(
        chunks=chunks,
        shards=shards,
        codecs=codecs,
        chunk_key_encoding=chunk_key_encoding,
        zarr_format=int(zarr_format),
    )
    budget = _memory_budget(memory_budget)
    if product_name == "":
        raise click.UsageError("--product-name must not be empty.")
    source = open_target(
        ctx,
        command="zarr rechunk",
        target=source_uri.to_str(),
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    json_out = output_format == "json"
    report = echo_progress if json_out else echo_report
    report(f"memory budget {budget} bytes, {workers} workers")
    result = rechunk_product(
        source,
        target=output_uri,
        profile=layout,
        memory_budget=budget,
        workers=workers,
        product_name=product_name,
        dry_run=dry_run,
        report=report,
        warn=echo_warning,
    )
    if json_out:
        echo_json(_payload(result))
