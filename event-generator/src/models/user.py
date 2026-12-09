import uuid
import random
from datetime import datetime, timezone
from typing import Dict, Any, Optional


class User:

    VALID_DEVICES = ["Android", "iOS"]

    def __init__(self, user_id: Optional[str] = None, device: Optional[str] = None):
        self.user_id = user_id or str(uuid.uuid4())
        self.device = device or self._random_device()
        self.created_at = datetime.now(timezone.utc)
        self.last_seen = self.created_at

    def is_valid(self) -> bool:
        if not isinstance(self.user_id, str) or not self.user_id.strip():
            return False
        return self.device in self.VALID_DEVICES

    def _random_device(self) -> str:
        return random.choice(self.VALID_DEVICES)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "user_id": self.user_id,
            "device": self.device,
            "created_at": self.created_at.isoformat(),
            "last_seen": self.last_seen.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "User":
        user = cls(user_id=data.get("user_id"), device=data.get("device"))
        last_seen = data.get("last_seen")
        if last_seen:
            user.last_seen = datetime.fromisoformat(last_seen)
        return user
