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

"""``firecube archive create``."""

# pyright: reportMissingImports=false, reportCallIssue=false

from __future__ import annotations

import functools
import warnings

import click

from firecube import ArchiveCreatePlan, StorageDriverConfig, open_product
from firecube.cli._ctx import get_config, get_storage_config
from firecube.cli._errors import echo_rendered
from firecube.cli._shared_options import (
    archive_uri_option,
    dry_run_flag,
    target_uri_option,
    yes_flag,
)
from firecube.cli._uri_policy import (
    apply_smart_default,
    parse_and_validate_uri,
)
from firecube.cli.archive._common import _require_overwrite_confirmation
from firecube.core.config import get_archive_defaults


@click.command(
    "create",
    epilog="""\b
Examples:
  # write a full zip archive (zip is the default format)
  firecube archive create \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --archive file:///data/archives/MY_PRODUCT.zip
  # show the plan only
  firecube archive create \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --archive file:///data/archives/MY_PRODUCT.zip \\
    --dry-run
  # write an incremental zip archive of the changes since release 1.0
  firecube archive create \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --archive file:///data/archives/MY_PRODUCT-since-1.0.zip \\
    --since 1.0
  # deprecated: write a .tgm archive of one time range (v0.2.0 removes .tgm creation)
  firecube archive create \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --archive file:///data/archives/MY_PRODUCT.tgm \\
    --archive-format tensogram \\
    --start-date 2024-01-01 \\
    --end-date 2024-02-01
See also: firecube archive restore, firecube archive info, firecube archive validate
""",
)
@target_uri_option(tier="write")
@click.option(
    "--archive-format",
    "archive_format",
    required=False,
    default="zip",
    show_default=True,
    type=click.Choice(["zip", "tensogram"], case_sensitive=False),
    help="archive file format to write; tensogram creation is deprecated, v0.2.0 removes it",
)
@archive_uri_option(tier="write")
@click.option(
    "--storage-type",
    "storage_type",
    required=False,
    type=click.Choice(["local", "s3"], case_sensitive=False),
)
@click.option(
    "--storage-driver",
    "storage_driver",
    required=False,
    type=click.Choice(["fsspec", "obstore"], case_sensitive=False),
)
@click.option(
    "--storage-anonymous",
    "storage_anonymous",
    is_flag=True,
    default=None,
    help=(
        "Use anonymous access for public S3 buckets. Overrides any credentials "
        "in the environment or config file."
    ),
)
@click.option("--start-date", default=None, help="ISO 8601 start date for time range filter")
@click.option("--end-date", default=None, help="ISO 8601 end date for time range filter")
@click.option("-g", "--group", default=None, help="product group to archive (e.g. F024, NORDLIS)")
@click.option("--variables", default=None, help="comma-separated variable names to include")
@click.option(
    "--compression",
    default=None,
    type=click.Choice(["blosc2", "szip", "zstd", "lz4", "zfp", "sz3"]),
    help="compression codec for .tgm encoding (default: zstd)",
)
@click.option(
    "--since",
    "since",
    default=None,
    metavar="REF",
    help=(
        "write an incremental zip archive against REF, a release version or else a "
        "snapshot id whose inventory an earlier zip archive recorded; restore applies "
        "the chain"
    ),
)
@click.option("--overwrite", is_flag=True, default=False, help="overwrite existing target file")
@click.option(
    "--allow-nan/--no-allow-nan",
    default=None,
    help="allow NaN values in archive (default: true)",
)
@click.option(
    "--allow-inf/--no-allow-inf",
    default=None,
    help="allow Inf values in archive (default: true)",
)
@dry_run_flag
@yes_flag
@click.pass_context
def create(
    ctx: click.Context,
    target: str,
    archive: str,
    archive_format: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    start_date: str | None,
    end_date: str | None,
    group: str | None,
    variables: str | None,
    compression: str | None,
    since: str | None,
    overwrite: bool,
    allow_nan: bool | None,
    allow_inf: bool | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """convert a Zarr store to a .zip archive, or to a deprecated .tgm archive

    writes a single portable .zip file by default. archiving a product records a
    snapshot and an inventory; use --since to write only the changes since a release
    or such a snapshot. --archive-format tensogram writes a .tgm file, encoded with
    the chosen codec (default: zstd). Only tensogram takes --start-date, --end-date,
    --group and --variables, and only tensogram applies --compression. tensogram
    creation is deprecated: v0.2.0 removes it, and restore of existing .tgm files stays.
    """

    def echo_deprecation_notice() -> None:
        click.echo(
            "Warning: --archive-format tensogram is deprecated. v0.2.0 removes creation "
            "of .tgm archives; restore of existing .tgm files stays. Use zip.",
            err=True,
        )

    try:
        target_uri = parse_and_validate_uri(target, param_hint="--target")
        storage_type = apply_smart_default(target_uri, storage_type)
        archive_uri = parse_and_validate_uri(archive, param_hint="--archive")
        if archive_uri.is_remote():
            raise click.ClickException("Remote artifacts not yet supported")
    except click.ClickException:
        # A refused URI keeps the notice the command always printed first.
        if archive_format == "tensogram":
            echo_deprecation_notice()
        raise
    archive_abs = archive_uri.path
    if archive_format == "tensogram" and archive_abs.lower().endswith(".zip"):
        # Restore picks the reader by suffix, so a tensogram archive at a .zip path never restores.
        raise click.UsageError(
            "--archive names a .zip file, but the archive format is tensogram. "
            "Name a .tgm file, or use --archive-format zip."
        )
    if archive_format == "tensogram":
        echo_deprecation_notice()
    if archive_format == "zip" and archive_abs.lower().endswith(".tgm"):
        # Restore picks the reader by suffix, so a zip written to a .tgm path never restores.
        raise click.UsageError(
            "--archive names a .tgm file, but the archive format is zip. "
            "Name a .zip file; --archive-format tensogram (deprecated) writes .tgm."
        )

    storage_config = get_storage_config(
        ctx,
        overrides={
            "storage_type": storage_type,
            "storage_driver": storage_driver,
            "anonymous": storage_anonymous,
        },
        cache=False,
    )
    if storage_config.anonymous:
        raise click.UsageError(
            "archive create writes a record into the product's control plane and needs "
            "write access; anonymous storage access is not supported."
        )

    cfg = get_config(ctx)
    archive_defaults = get_archive_defaults(cfg)

    if compression is None:
        compression = str(archive_defaults.get("compression", "zstd"))
    if not overwrite:
        overwrite = bool(archive_defaults.get("overwrite", False))
    if allow_nan is None:
        allow_nan = bool(archive_defaults.get("allow_nan", True))
    if allow_inf is None:
        allow_inf = bool(archive_defaults.get("allow_inf", True))

    _require_overwrite_confirmation(overwrite=overwrite, yes_i_really_mean_it=yes_i_really_mean_it)

    variable_list = [v.strip() for v in variables.split(",")] if variables else None

    # A store that records no label opens under its normalised URI.
    product = ctx.with_resource(
        open_product(
            target_uri,
            format="zarr",
            driver=StorageDriverConfig.from_storage_config(storage_config),
            require_label=False,
        )
    )

    with warnings.catch_warnings():
        # The notice above is the command's own; the method's DeprecationWarning would repeat it.
        warnings.simplefilter("ignore", DeprecationWarning)
        created = product.archive.create(
            archive,
            format=archive_format,
            overwrite=overwrite,
            group=group,
            variables=variable_list,
            start_date=start_date,
            end_date=end_date,
            compression=compression,
            allow_nan=allow_nan,
            allow_inf=allow_inf,
            since=since,
            warn=functools.partial(echo_rendered, err=True),
            dry_run=dry_run,
        )
    if isinstance(created, ArchiveCreatePlan):
        click.echo(f"[dry-run] Would archive: {target} -> {created.archive_path}")
        if created.since is not None:
            click.echo(f"  Since: {created.since} (predecessor {created.predecessor})")
        if created.group:
            click.echo(f"  Group: {created.group}")
        if created.start_date or created.end_date:
            click.echo(f"  Time range: {created.start_date or '*'} -> {created.end_date or '*'}")
        click.echo(f"  Compression: {created.compression or 'zstd'}")
        return

    click.echo(f"Archive created: {created.target}")
    if created.predecessor is not None:
        click.echo(f"  Since: {since} (predecessor {created.predecessor})")
    if created.snapshot is not None:
        click.echo(f"  Snapshot: {created.snapshot}")
    tgm_result = created.tgm_summary
    if tgm_result is not None:
        if tgm_result.get("groups"):
            click.echo(f"  Groups: {', '.join(g or '(root)' for g in tgm_result['groups'])}")
        click.echo(f"  Variables: {', '.join(tgm_result['variables'])}")
        if tgm_result.get("time_range"):
            tr = tgm_result["time_range"]
            click.echo(f"  Time range: {tr.get('start')} → {tr.get('end')} ({tr.get('n')} steps)")
        elif any(tgm_result.get("time_ranges", {}).values()):
            click.echo(f"  Time ranges: {len(tgm_result['time_ranges'])} groups")
        if tgm_result.get("skipped"):
            click.echo(
                f"  Skipped: {', '.join(tgm_result['skipped'])} (unsupported dtype)", err=True
            )

    size_mb = created.file_size_bytes / (1024 * 1024)
    click.echo(f"  Size: {size_mb:.2f} MB")
