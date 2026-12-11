"""A bar-volume ceiling for modeled fills and exact unfilled-quantity audit."""

from dataclasses import dataclass, field
from datetime import date


def clip_volume(requested: int, available: int) -> int:
    return min(requested, max(0, available))


@dataclass(frozen=True)
class VolumeAudit:
    session: date
    instrument: str
    requested_quantity: int
    filled_quantity: int
    volume_limit: int
    reason: str = field(init=False, default="insufficient_volume")
    unfilled_quantity: int = field(init=False)

    def __post_init__(self):
        object.__setattr__(
            self, "unfilled_quantity", self.requested_quantity - self.filled_quantity
        )
