import json
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, Optional


class Event:
    REQUIRED_FIELDS = ["event_id", "user_id", "event_type", "timestamp", "device"]
    OPTIONAL_FIELDS = ["screen"]

    VALID_EVENT_TYPES = [
        "app_open",
        "app_close",
        "screen_view",
        "search",
        "product_view",
        "add_to_cart",
        "purchase",
        "click",
        "signup",
        "login",
        "scroll",
        "share",
    ]

    VALID_DEVICES = ["Android", "iOS"]

    def __init__(
        self,
        event_id: Optional[str] = None,
        user_id: Optional[str] = None,
        event_type: Optional[str] = None,
        timestamp: Optional[str] = None,
        device: Optional[str] = None,
        screen: Optional[str] = None,
    ):
        self.event_id = event_id or f"evt_{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
        self.timestamp = timestamp or datetime.now(timezone.utc).isoformat()
        self.screen = screen

        if user_id is None or (isinstance(user_id, str) and not user_id.strip()):
            raise ValueError("user_id is required and cannot be empty.")

        if event_type is not None and event_type not in self.VALID_EVENT_TYPES:
            raise ValueError(
                f"Invalid event_type '{event_type}'. "
                f"Must be one of: {self.VALID_EVENT_TYPES}"
            )

        if device is not None and device not in self.VALID_DEVICES:
            raise ValueError(
                f"Invalid device '{device}'. Must be one of: {self.VALID_DEVICES}"
            )

        self.user_id = user_id
        self.event_type = event_type or "app_open"
        self.device = device or "Android"

    def is_valid(self) -> bool:
        """Validate the event against the schema requirements."""
        for field in self.REQUIRED_FIELDS:
            value = getattr(self, field, None)
            if value is None or value == "":
                return False

        if self.device not in self.VALID_DEVICES:
            return False

        if self.event_type not in self.VALID_EVENT_TYPES:
            return False

        return True

    def to_dict(self) -> Dict[str, Any]:
        data = {
            "event_id": self.event_id,
            "user_id": self.user_id,
            "event_type": self.event_type,
            "timestamp": self.timestamp,
            "device": self.device,
        }
        if self.screen is not None:
            data["screen"] = self.screen
        return data

    def to_json(self) -> str:
        """Convert event to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Event":
        """Create Event from dictionary."""
        return cls(
            event_id=data.get("event_id"),
            user_id=data.get("user_id"),
            event_type=data.get("event_type"),
            timestamp=data.get("timestamp"),
            device=data.get("device"),
            screen=data.get("screen"),
        )

    @classmethod
    def from_json(cls, json_str: str) -> "Event":
        """Create Event from JSON string."""
        data = json.loads(json_str)
        return cls.from_dict(data)
