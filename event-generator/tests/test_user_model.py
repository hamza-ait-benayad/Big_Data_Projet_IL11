"""Tests for the User model validation."""

import unittest
from datetime import timezone

from src.models.user import User


class TestUserModel(unittest.TestCase):
    def test_valid_user(self):
        user = User(user_id="user_001", device="Android")
        self.assertTrue(user.is_valid())

    def test_default_user_is_valid(self):
        self.assertTrue(User().is_valid())

    def test_created_at_is_timezone_aware(self):
        user = User(user_id="user_001", device="Android")
        self.assertIsNotNone(user.created_at.tzinfo)
        self.assertEqual(user.created_at.tzinfo, timezone.utc)

    def test_empty_user_id_is_invalid(self):
        user = User(user_id="user_001", device="Android")
        user.user_id = ""
        self.assertFalse(user.is_valid())

    def test_whitespace_user_id_is_invalid(self):
        user = User(user_id="user_001", device="Android")
        user.user_id = "   "
        self.assertFalse(user.is_valid())

    def test_non_string_user_id_is_invalid(self):
        user = User(user_id="user_001", device="Android")
        user.user_id = 123
        self.assertFalse(user.is_valid())

    def test_unsupported_device_is_invalid(self):
        user = User(user_id="user_001", device="Windows")
        self.assertFalse(user.is_valid())

    def test_supported_devices(self):
        for device in User.VALID_DEVICES:
            self.assertTrue(User(user_id="user_001", device=device).is_valid())

    def test_to_dict_roundtrip(self):
        user = User(user_id="user_001", device="iOS")
        data = user.to_dict()
        restored = User.from_dict(data)
        self.assertEqual(restored.user_id, user.user_id)
        self.assertEqual(restored.device, user.device)


if __name__ == "__main__":
    unittest.main()
