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

"""Shared helpers for the ``firecube zarr`` command package and ``firecube adopt``."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Sequence
from typing import Any, Literal

import click

from firecube.cli._ctx import get_storage_config
from firecube.cli._errors import render
from firecube.cli._shared_options import (
    format_option,
    product_name_option,
    storage_driver_option,
    storage_type_option,
    target_uri_option,
)
from firecube.cli._typed_options import coerce_options_for_plugin
from firecube.cli._uri_policy import apply_smart_default, parse_and_validate_uri
from firecube.core.errors import Message, Param
from firecube.ingestor.errors import RemovedConfigKeyError
from firecube.ingestor.runtime.configure import configure_ingestor
from firecube.operations import Product, StorageDriverConfig, open_product
from firecube.sdk import ExecutionParams, PluginContext

logger = logging.getLogger("firecube.cli.zarr")

SET_ATTRS_ID = "firecube:set-attrs"
"""The built-in Zarr metadata revision that ``zarr metadata set`` applies."""


def echo_json(payload: Any) -> None:
    """Print *payload* as JSON with sorted keys."""
    click.echo(json.dumps(payload, indent=2, sort_keys=True))


def echo_warning(line: str) -> None:
    """Print a bookkeeping warning line to stderr, rendered for the running command."""
    click.echo(render(line), err=True)


def echo_report(line: str) -> None:
    """Print a progress line to stdout, rendered for the running command."""
    click.echo(render(line))


def echo_progress(line: str) -> None:
    """Print a progress line to stderr, rendered for the running command.

    Stdout stays machine-readable.
    """
    click.echo(render(line), err=True)


def product_options(tier: Literal["write", "inspect"], *, product_name: bool = False) -> Any:
    """Return the decorator that adds the options of a command bound to one product.

    The options are ``--target``, ``--storage-type``, ``--storage-driver``,
    ``--storage-anonymous`` and ``--format``. With ``product_name``, ``--product-name`` joins them.
    """

    def decorator(func: Any) -> Any:
        func = format_option(("table", "json"))(func)
        func = storage_driver_option(required=False)(func)
        func = storage_type_option(
            required=False,
            extra_help="Inferred from URI scheme when omitted (file://→local, s3://→s3).",
        )(func)
        if product_name:
            func = product_name_option(required=True)(func)
        return target_uri_option(tier)(func)

    return decorator


def open_target(
    ctx: click.Context,
    *,
    command: str,
    target: str,
    product_name: str | None = None,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    writable: bool,
) -> Product:
    """Admit ``--target`` and open its product until the command's context closes.

    Without ``product_name`` the store must record a label. With it, a store that records
    none opens under ``product_name``.

    Raises:
        click.BadParameter: The target fails the URI rule.
        click.UsageError: The storage type contradicts the scheme, ``product_name`` is
            empty, or a writing command is given anonymous access.
        ProductLabelMissingError: The store records no label and none is given.
        ProductLabelMismatchError: The store records a label other than ``product_name``.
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
    if product_name == "":
        raise click.UsageError(
            render(Message("{name} must not be empty.", name=Param("product_name")))
        )
    driver = StorageDriverConfig.from_storage_config(storage_config)
    return ctx.with_resource(
        open_product(
            target_uri,
            format="zarr",
            driver=driver,
            product_name=product_name,
            require_label=product_name is None,
        )
    )


def _split_pair(item: str, flag: str) -> tuple[str, str]:
    key, sep, value = item.partition("=")
    if not sep or not key:
        raise click.BadParameter(f"expected KEY=VALUE, got {item!r}", param_hint=flag)
    return key, value


def merge_step_options(
    step_id: str,
    *,
    options: Iterable[str],
    sets: Sequence[str],
    removes: Sequence[str],
    node: str | None,
) -> dict[str, Any]:
    """Merge ``--option``, ``--set``, ``--remove`` and ``--node`` into one mapping.

    A key given once by ``--option`` is a string; a key given more than once is a list in
    the order given. ``--set`` and ``--remove`` fill the keys ``set`` and ``remove`` as
    lists, appended to any ``--option`` values of those keys. ``--node`` fills ``node``.
    For the built-in metadata revision, ``set`` and ``remove`` are lists even when
    ``--option`` gives them once, and ``node`` is a string.

    Raises:
        click.BadParameter: An ``--option`` item is not ``KEY=VALUE``.
        click.UsageError: A set-attrs flag is given for another metadata revision, or
            ``node`` is given both by ``--node`` and by ``--option``.
    """
    pairs: dict[str, list[str]] = {}
    for item in options:
        key, value = _split_pair(item, "--option")
        pairs.setdefault(key, []).append(value)
    merged: dict[str, Any] = {k: v[0] if len(v) == 1 else v for k, v in pairs.items()}

    flagged = bool(sets or removes or node is not None)
    if flagged and step_id != SET_ATTRS_ID:
        raise click.UsageError(
            f"--set, --remove and --node apply to the metadata revision {SET_ATTRS_ID} only; "
            "pass options of another metadata revision with --option KEY=VALUE."
        )
    if step_id == SET_ATTRS_ID:
        if len(pairs.get("node", [])) > 1:
            raise click.UsageError(
                f"give --option node=PATH once for the metadata revision {SET_ATTRS_ID}."
            )
        for key, values in (("set", sets), ("remove", removes)):
            if values or key in pairs:
                merged[key] = [*pairs.get(key, []), *values]
    if node is not None:
        if "node" in merged:
            raise click.UsageError("give the node with --node or --option node=PATH, not both.")
        merged["node"] = node
    return merged


def _configure_ingestor_for_cli(
    ingestor: Any,
    *,
    target: str,
    options: Sequence[tuple[str, object]] = (),
    run_id: str,
    source: str = "",
    sources: tuple[str, ...] = (),
    storage: Any = None,
    input_filters: list[str] | None = None,
    stac_search: dict[str, Any] | None = None,
    execution: ExecutionParams | None = None,
) -> PluginContext:
    """Build and configure a PluginContext for CLI zarr commands.

    Mirrors the tier-configuration path used by `ingest`. Coerces plugin
    options through `coerce_options_for_plugin`, then delegates to
    `configure_ingestor`. ``execution`` becomes the context's `ExecutionParams`.
    """
    coerced_options = coerce_options_for_plugin(ingestor.name, tuple(options))
    try:
        return configure_ingestor(
            ingestor,
            target=target,
            options=dict(coerced_options),
            run_id=run_id,
            source=source,
            sources=sources,
            storage=storage,
            input_filters=input_filters,
            stac_search=stac_search,
            execution=execution,
        )
    except RemovedConfigKeyError as exc:
        raise click.UsageError(render(exc)) from exc
