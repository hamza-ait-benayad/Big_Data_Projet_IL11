import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from schemas.event_contract import event_validator, normalize_event_ids, validate_event


class Event:
    REQUIRED_FIELDS = event_validator().schema["required"]
    OPTIONAL_FIELDS = ["screen", "properties", "session_id"]
    VALID_EVENT_TYPES = event_validator().schema["properties"]["event_type"]["enum"]
    VALID_DEVICES = event_validator().schema["properties"]["device"]["enum"]

    def __init__(
        self,
        event_id: Optional[str] = None,
        user_id: Optional[str] = None,
        event_type: Optional[str] = None,
        timestamp: Optional[str] = None,
        device: Optional[str] = None,
        screen: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        *,
        session_id: Optional[str] = None,
    ):
        attributes = {"properties": properties}
        if user_id is not None:
            attributes["user_id"] = user_id
        if session_id is not None:
            attributes["session_id"] = session_id
        attributes = normalize_event_ids(attributes)
        user_id = attributes.get("user_id")

        self.event_id = event_id or f"evt_{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
        self.timestamp = timestamp or datetime.now(timezone.utc).isoformat()
        self.screen = screen
        self.properties = attributes["properties"]
        self.session_id = attributes.get("session_id")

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
        try:
            validate_event(self.to_dict())
        except ValueError:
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
        if self.session_id is not None:
            data["session_id"] = self.session_id
        if self.properties is not None:
            data["properties"] = self.properties
        return normalize_event_ids(data)

    def to_json(self) -> str:
        """Convert event to JSON string."""
        return json.dumps(self.to_dict(), allow_nan=False)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Event":
        """Create Event from dictionary."""
        data = normalize_event_ids(data)
        validate_event(data)
        return cls(
            event_id=data.get("event_id"),
            user_id=data.get("user_id"),
            event_type=data.get("event_type"),
            timestamp=data.get("timestamp"),
            device=data.get("device"),
            screen=data.get("screen"),
            properties=data.get("properties"),
            session_id=data.get("session_id"),
        )

    @classmethod
    def from_json(cls, json_str: str) -> "Event":
        """Create Event from JSON string."""
        data = json.loads(json_str)
        return cls.from_dict(data)
