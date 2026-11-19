# Copyright 2026 DeepMind Technologies Limited
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Structures for specifying experiment lineage."""

import dataclasses


@dataclasses.dataclass(frozen=True, kw_only=True)
class LineageParent:
  """User-specified parent relationship for experiment lineage.

  Records lineage provenance only; does not affect scheduling or execution.

  Attributes:
    xid: XID of the parent experiment.
    reason: Optional human-readable description of the lineage relationship.
  """

  xid: int
  reason: str = ''

  def __post_init__(self) -> None:
    if self.xid <= 0:
      raise ValueError(
          f'LineageParent xid must be a positive integer, got {self.xid!r}.'
      )
