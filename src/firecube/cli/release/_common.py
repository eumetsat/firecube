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

"""Options, product opening and output helpers shared by the ``firecube release`` commands."""

from __future__ import annotations

import json
from typing import Any, Literal

import click

from firecube.cli._ctx import get_storage_config
from firecube.cli._errors import render
from firecube.cli._shared_options import (
    format_option,
    storage_driver_option,
    storage_type_option,
    target_uri_option,
)
from firecube.cli._uri_policy import apply_smart_default, parse_and_validate_uri
from firecube.operations import Product, StorageDriverConfig, StorageUri, open_product


def parse_output(output: str) -> StorageUri:
    """Admit ``--output``: the URI rule, and a ``.zip`` artifact only on a local path.

    Raises:
        click.BadParameter: The value fails the URI rule.
        click.UsageError: The value is a remote ``.zip`` URI.
    """
    output_uri = parse_and_validate_uri(output, param_hint="--output")
    if output_uri.is_remote() and output_uri.path.rstrip("/").lower().endswith(".zip"):
        raise click.UsageError(
            "Invalid value for '--output': a zip artifact is a local file:// URI; "
            "name a directory to write a Zarr store to s3."
        )
    return output_uri


def echo_json(payload: Any) -> None:
    """Print *payload* as JSON with sorted keys."""
    click.echo(json.dumps(payload, indent=2, sort_keys=True))


def echo_warning(line: str) -> None:
    """Print a bookkeeping warning line to stderr, rendered for the running command."""
    click.echo(render(line), err=True)


def echo_progress(line: str) -> None:
    """Print a progress line to stderr, so stdout stays machine-readable."""
    click.echo(line, err=True)


def release_options(tier: Literal["write", "inspect"]) -> Any:
    """Return the decorator that adds the options every release command takes.

    The options are ``--target``, ``--storage-type``,
    ``--storage-driver``, ``--storage-anonymous`` and ``--format``.
    """

    def decorator(func: Any) -> Any:
        func = format_option(("table", "json"))(func)
        func = storage_driver_option(required=False)(func)
        func = storage_type_option(
            required=False,
            extra_help="Inferred from URI scheme when omitted (file://→local, s3://→s3).",
        )(func)
        return target_uri_option(tier)(func)

    return decorator


def open_target(
    ctx: click.Context,
    *,
    command: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    writable: bool,
) -> Product:
    """Admit ``--target`` and open its product, under the recorded label, until the context closes.

    Raises:
        click.BadParameter: The target fails the URI rule.
        click.UsageError: The storage type contradicts the scheme, or a writing command is
            given anonymous access.
        ProductLabelMissingError: The store records no product label.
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
    if writable and storage_config.anonymous:
        raise click.UsageError(
            f"{command} writes under .firecube/ and needs write access; "
            "anonymous storage access is not supported."
        )
    driver = StorageDriverConfig.from_storage_config(storage_config)
    return ctx.with_resource(open_product(target_uri, format="zarr", driver=driver))
