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

"""``firecube zarr metadata``: commands on the Zarr metadata documents of a product.

The commands register with ``@click.command`` and the group imports them; the
other order is circular.
"""

from __future__ import annotations

import click

from firecube.cli.zarr.metadata._consolidate import consolidate


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
def metadata() -> None:
    """Manage the Zarr metadata of a product

    These commands change Zarr metadata documents and never a chunk. Use zarr
    metadata consolidate to refresh the consolidated metadata image after arrays grew.
    """


metadata.add_command(consolidate)

__all__ = ["metadata"]
