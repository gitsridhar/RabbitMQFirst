from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from typing import Any


@dataclass(frozen=True)
class ConsumerHealthSnapshot:
    healthy: bool
    connected: bool
    queue_name: str
    inbox_depth: int
    inbox_capacity: int
    processed: int
    retried: int
    dead_lettered: int
    pending_messages: int | None = None
    details: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)
