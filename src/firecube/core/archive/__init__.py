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

"""Single-file archives of a Zarr product, in the ZIP and Tensogram formats.

`zip` holds the ZIP archive and its backup chain. `tensogram` holds the `.tgm`
archive. The package imports nothing, so loading it loads neither format. No module
of `tensogram` imports a module of `zip`, and no module of `zip` imports one of `tensogram`.
Code that both formats need lives in `_common`.
"""
