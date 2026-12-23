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

import pytest

from firecube.core.controlplane.types import scopes_meet
from firecube.ingestor.runtime.resume_guard import _ranges_overlap_inclusive_vs_halfopen

_OVERLAP_ROWS = (
    # (row id, inclusive range, half-open range, overlaps)
    ("back_to_back_disjoint", (0, 9), (10, 20), False),
    ("boundary_overlap_inclusive_end_meets_halfopen_start", (0, 10), (10, 20), True),
    ("complete_overlap", (5, 15), (0, 20), True),
    ("completely_disjoint_high", (100, 200), (0, 50), False),
)


@pytest.mark.unit
def test_ranges_overlap_inclusive_vs_halfopen(subtests):
    for row_id, inclusive, half_open, expected in _OVERLAP_ROWS:
        with subtests.test(msg=f"test_{row_id}"):
            assert _ranges_overlap_inclusive_vs_halfopen(inclusive, half_open) is expected


_SCOPE_ROWS = (
    # (row id, range a, group a, range b, group b, meets)
    ("other_group_does_not_meet", (0, 3), "g1", (0, 3), "g2", False),
    ("disjoint_ranges_do_not_meet", (0, 3), None, (5, 9), None, False),
    ("disjoint_ranges_reversed_do_not_meet", (5, 9), None, (0, 3), None, False),
    ("adjacent_halfopen_ranges_do_not_meet", (0, 3), None, (3, 5), None, False),
    ("adjacent_halfopen_ranges_reversed_do_not_meet", (3, 5), None, (0, 3), None, False),
    ("same_range_meets_only_stale_resume_admits", (0, 3), None, (0, 3), None, True),
    ("range_against_no_range_meets_so_staleness_is_the_callers", (0, 3), None, None, None, True),
    ("no_range_against_range_meets_so_staleness_is_the_callers", None, None, (0, 3), None, True),
    ("no_range_against_no_range_meets", None, None, None, None, True),
    ("group_against_no_group_meets", (0, 3), "g1", (0, 3), None, True),
    ("no_group_against_group_meets", (0, 3), None, (0, 3), "g1", True),
    ("same_group_same_range_meets", (0, 3), "g1", (0, 3), "g1", True),
    ("overlap_by_one_slot_meets", (0, 4), None, (3, 6), None, True),
    ("overlap_by_one_slot_reversed_meets", (3, 6), None, (0, 4), None, True),
    ("containment_meets", (0, 10), None, (3, 5), None, True),
    ("containment_reversed_meets", (3, 5), None, (0, 10), None, True),
    ("different_set_groups_with_absent_range_do_not_meet", None, "g1", None, "g2", False),
)


@pytest.mark.unit
def test_scopes_meet_rows(subtests):
    for row_id, range_a, group_a, range_b, group_b, expected in _SCOPE_ROWS:
        with subtests.test(msg=f"test_{row_id}"):
            assert scopes_meet(range_a, group_a, range_b, group_b) is expected
