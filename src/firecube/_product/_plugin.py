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

"""Build and configure a plugin for the product methods that need one.

A caller names the plugin by its class or by its registered name, never by an instance.
The methods build the instance themselves, once per call.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from firecube.core.errors import ConfigurationError
from firecube.ingestor.contracts.interfaces import Ingestor
from firecube.ingestor.registry import loader
from firecube.ingestor.runtime.configure import configure_ingestor
from firecube.ingestor.templates.direct_zarr import DirectZarrIngestor

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.ingestor.types.context import ExecutionParams, PluginContext

type PluginRef = type[Ingestor] | str
"""A plugin, given as its class or as the name it is registered under."""


def resolve_plugin(plugin: PluginRef) -> tuple[str, type[Ingestor]]:
    """Return the registered name and the class of `plugin`.

    A name is looked up among the registered plugins, then among those the installed
    entry points register. A class unknown to the registry keeps the name its
    instances take: its `name` attribute, else its lowercased class name.

    Raises:
        TypeError: `plugin` is neither a class nor a string, for example an instance.
        ValueError: No plugin is registered under the name `plugin`.
    """
    if isinstance(plugin, str):
        plugins = (
            loader.AVAILABLE_INGESTORS
            if plugin in loader.AVAILABLE_INGESTORS
            else loader.discover_ingestors()
        )
        if plugin not in plugins:
            raise ValueError(f"Unknown plugin '{plugin}'.")
        return plugin, plugins[plugin]
    if not isinstance(plugin, type):
        raise TypeError(
            f"Pass the plugin as its class or its registered name, not as {type(plugin).__name__!r}."
        )
    return str(getattr(plugin, "name", plugin.__name__.lower())), plugin


def build_plugin(product: Product, plugin_cls: type[Ingestor], *, with_control_plane: bool) -> Any:
    """Build one instance of `plugin_cls`, bound to the control plane of `product` on request.

    With `with_control_plane`, a constructor that names `chunk_manager` or accepts
    `**kwargs` receives the product's manager, which the product closes. Any other
    constructor is called with no argument. An exception the constructor raises
    propagates unchanged.
    """
    if with_control_plane and _takes_chunk_manager(plugin_cls):
        return plugin_cls(chunk_manager=product.manager)  # pyright: ignore[reportCallIssue]
    return plugin_cls()


def _takes_chunk_manager(plugin_cls: type[Any]) -> bool:
    """Whether the constructor of `plugin_cls` names `chunk_manager` or accepts `**kwargs`."""
    try:
        parameters = inspect.signature(plugin_cls.__init__).parameters
    except (TypeError, ValueError):
        return False
    return "chunk_manager" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def require_direct_zarr(ingestor: Any, *, plugin_name: str, action: str) -> None:
    """Refuse a plugin that does not write Zarr stores in slot-range parallel.

    Raises:
        ConfigurationError: `ingestor` is not a `DirectZarrIngestor`.
    """
    if not isinstance(ingestor, DirectZarrIngestor):
        raise ConfigurationError(
            f"Plugin '{plugin_name}' does not support {action}. "
            "It is available for plugins that write Zarr stores in parallel."
        )


def configure_plugin(
    ingestor: Any,
    product: Product,
    *,
    run_id: str,
    options: Mapping[str, object] | None = None,
    sources: Sequence[str] = (),
    input_filters: list[str] | None = None,
    stac_search: dict[str, Any] | None = None,
    execution: ExecutionParams | None = None,
) -> PluginContext:
    """Configure `ingestor` with typed `options` and return its plugin context.

    The context's target is the product URI. Options are not parsed from strings.

    Raises:
        ValueError: `options` holds a key no configuration tier owns.
        RemovedConfigKeyError: `options` holds a removed key.
        ConfigurationError: `options` holds a field of `ExecutionParams`.
    """
    return configure_ingestor(
        ingestor,
        target=product.identity.product_uri.to_str(),
        options=dict(options or {}),
        run_id=run_id,
        sources=tuple(sources),
        input_filters=input_filters,
        stac_search=stac_search,
        execution=execution,
    )


def source_tuple(input_data: str | Sequence[str] | None) -> tuple[str, ...]:
    """Return the sources of `input_data` in order; `None` gives none."""
    if input_data is None:
        return ()
    if isinstance(input_data, str):
        return (input_data,)
    return tuple(input_data)
