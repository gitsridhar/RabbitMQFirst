from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


@dataclass(frozen=True)
class WorkEvent:
    event_id: str
    sequence: int
    source: str
    created_at: str
    payload: dict[str, Any]

    @classmethod
    def create(cls, sequence: int, source: str = "generator") -> "WorkEvent":
        return cls(
            event_id=str(uuid4()),
            sequence=sequence,
            source=source,
            created_at=datetime.now(timezone.utc).isoformat(),
            payload={
                "kind": "sample-work",
                "priority": sequence % 5,
                "value": sequence * 2,
            },
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        import json

        return json.dumps(self.to_dict(), separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_json(cls, body: bytes) -> "WorkEvent":
        import json

        data = json.loads(body.decode("utf-8"))
        return cls(
            event_id=data["event_id"],
            sequence=int(data["sequence"]),
            source=data["source"],
            created_at=data["created_at"],
            payload=dict(data["payload"]),
        )
