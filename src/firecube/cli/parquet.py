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

"""Parquet-related helper commands for the Firecube CLI."""

from __future__ import annotations

import json

import click

from firecube import StorageDriverConfig, open_product
from firecube.cli._ctx import get_storage_config
from firecube.cli._exit_codes import ExitCode
from firecube.cli._observability import start_observability
from firecube.cli._shared_options import (
    storage_driver_option,
    storage_type_option,
    target_uri_option,
)
from firecube.cli._uri_policy import apply_smart_default, parse_and_validate_uri
from firecube.core.errors import StorageError


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.pass_context
def parquet(ctx: click.Context) -> None:
    """validate and consolidate Parquet datasets

    Validation and consolidation of Parquet datasets. Use parquet validate to
    check file integrity and parquet consolidate to merge scattered files into
    a single optimized file.
    """
    start_observability(ctx, "firecube-parquet")
    ctx.ensure_object(dict)


@parquet.command(
    "validate",
    epilog="""\b
Examples:
  # validate all Parquet files for a product
  firecube parquet validate --target file:///data/products/MY_PRODUCT.parquet

See also: firecube parquet consolidate, firecube chunks list
""",
)
@target_uri_option(tier="inspect")
@storage_type_option(required=False)
@storage_driver_option(required=False)
@click.pass_context
def validate(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
) -> None:
    """validate Parquet files

    Checks PAR1 magic bytes at head and tail. Scans all .parquet files under
    the product path and reports any missing or corrupt files. Read-only; does
    not modify any data. Exits 1 when a file is invalid or none is found, and
    4 when the target does not exist.
    """
    target_uri = parse_and_validate_uri(target, param_hint="--target")
    storage_type = apply_smart_default(target_uri, storage_type)
    storage_config = get_storage_config(
        ctx,
        overrides={
            "storage_type": storage_type,
            "storage_driver": storage_driver,
            "anonymous": storage_anonymous,
        },
        cache=False,
    )
    driver_config = StorageDriverConfig.from_storage_config(storage_config)
    product = ctx.with_resource(
        open_product(target_uri, format="parquet", driver=driver_config, require_label=False)
    )

    result = product.parquet.validate()
    store_uri_str = result.store_uri
    if result.files_checked == 0:
        missing = not result.exists
        click.echo(
            json.dumps(
                {
                    "product": target,
                    "resolved": {"store_uri": store_uri_str, "root": store_uri_str},
                    "valid": False,
                    "error": "Target does not exist"
                    if missing
                    else "No .parquet files found under target",
                },
                indent=2,
            )
        )
        raise click.exceptions.Exit(ExitCode.RUNTIME_ERROR if missing else ExitCode.CHECK_FAILED)

    bad = [{"path": issue.path, "reason": issue.reason} for issue in result.invalid_files]
    payload = {
        "product": target,
        "resolved": {"store_uri": store_uri_str, "root": store_uri_str},
        "valid": not bad,
        "files_checked": result.files_checked,
        "invalid_files": bad[:20],
        "duration_s": round(result.duration_s, 3),
    }
    click.echo(json.dumps(payload, indent=2))
    if bad:
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED)


@parquet.command(
    "consolidate",
    epilog="""\b
Examples:
  # consolidate a product into a single file with default zstd compression
  firecube parquet consolidate --target file:///data/products/MY_PRODUCT.parquet \\
      --output file:///data/consolidated/MY_PRODUCT.parquet

\b
  # consolidate with explicit codec
  firecube parquet consolidate --target file:///data/products/MY_PRODUCT.parquet \\
      --output file:///data/consolidated/MY_PRODUCT.parquet --codec snappy

See also: firecube parquet validate
""",
)
@target_uri_option(tier="inspect")
@click.option(
    "-o",
    "--output",
    required=True,
    type=str,
    help="Output artifact URI (file:///abs/path); s3:// accepted but runtime support coming later",
)
@click.option("--codec", default="zstd", help="compression codec (default: zstd)")
@storage_type_option(required=False)
@storage_driver_option(required=False)
@click.pass_context
def consolidate(
    ctx: click.Context,
    target: str,
    output: str,
    codec: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
) -> None:
    """merge Parquet files into one

    Merges a scattered Parquet dataset into a single optimized file using
    DuckDB. Reads all .parquet files under the product path and writes a
    single consolidated file with the specified codec. The source dataset
    is not modified.
    """
    target_uri = parse_and_validate_uri(target, param_hint="--target")
    storage_type = apply_smart_default(target_uri, storage_type)
    output_uri = parse_and_validate_uri(output, param_hint="--output")
    if output_uri.is_remote():
        raise click.ClickException("Remote artifact output not yet supported")
    storage_conf = get_storage_config(
        ctx,
        overrides={
            "storage_type": storage_type,
            "storage_driver": storage_driver,
            "anonymous": storage_anonymous,
        },
        cache=False,
    )
    driver_config = StorageDriverConfig.from_storage_config(storage_conf)
    product = ctx.with_resource(
        open_product(target_uri, format="parquet", driver=driver_config, require_label=False)
    )

    try:
        result = product.parquet.consolidate(output=output_uri, codec=codec, report=click.echo)
    except StorageError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(
        json.dumps(
            {
                "status": "success",
                "source": target,
                "resolved_source": result.source,
                "output": result.output,
                "duration_s": result.duration_s,
            },
            indent=2,
        )
    )
