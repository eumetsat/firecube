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

"""The one place a CLI command starts observability and arranges its shutdown."""

from __future__ import annotations

import click

from firecube.core import observability


def start_observability(ctx: click.Context, service_name: str) -> None:
    """Start observability for `service_name` and shut it down when `ctx` closes.

    Shutdown clears the process-wide flag, so the next command in the same process configures
    logging again on its own streams.
    """
    observability.init_observability(service_name)
    ctx.call_on_close(observability.shutdown_observability)
