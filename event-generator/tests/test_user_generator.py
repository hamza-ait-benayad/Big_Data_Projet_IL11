"""Tests for UserGenerator and UserPool."""

import unittest

from src.generators.user_generator import UserGenerator, UserPool
from src.models.user import User


class TestUserGeneratorValidation(unittest.TestCase):
    def test_num_users_must_be_positive(self):
        with self.assertRaises(ValueError):
            UserGenerator(num_users=0)

    def test_empty_distribution_rejected(self):
        with self.assertRaises(ValueError):
            UserGenerator(device_distribution={})

    def test_invalid_device_rejected(self):
        with self.assertRaises(ValueError):
            UserGenerator(device_distribution={"Windows": 1.0})

    def test_non_numeric_weight_rejected(self):
        with self.assertRaises(ValueError):
            UserGenerator(device_distribution={"Android": "heavy"})

    def test_negative_weight_rejected(self):
        with self.assertRaises(ValueError):
            UserGenerator(device_distribution={"Android": -0.1, "iOS": 1.0})

    def test_zero_total_weight_rejected(self):
        with self.assertRaises(ValueError):
            UserGenerator(device_distribution={"Android": 0, "iOS": 0})


class TestUserGenerator(unittest.TestCase):
    def test_generate_users_count_and_validity(self):
        generator = UserGenerator(num_users=25, seed=1)
        users = generator.generate_users()

        self.assertEqual(len(users), 25)
        self.assertTrue(all(isinstance(u, User) for u in users))
        self.assertTrue(all(u.is_valid() for u in users))

    def test_single_device_distribution(self):
        generator = UserGenerator(
            num_users=10,
            device_distribution={"Android": 1.0},
            seed=3,
        )
        users = generator.generate_users()
        self.assertTrue(all(u.device == "Android" for u in users))

    def test_seed_is_deterministic(self):
        devices_a = [
            u.device
            for u in UserGenerator(num_users=50, seed=9).generate_users()
        ]
        devices_b = [
            u.device
            for u in UserGenerator(num_users=50, seed=9).generate_users()
        ]
        self.assertEqual(devices_a, devices_b)

    def test_get_user_ids_and_get_user(self):
        generator = UserGenerator(num_users=5, seed=2)
        users = generator.generate_users()

        ids = generator.get_user_ids()
        self.assertEqual(ids, [u.user_id for u in users])
        self.assertEqual(generator.get_user(ids[0]), users[0])
        self.assertIsNone(generator.get_user("does-not-exist"))


class TestUserPool(unittest.TestCase):
    def setUp(self):
        self.users = [
            User(user_id="user_001", device="Android"),
            User(user_id="user_002", device="iOS"),
        ]

    def test_len_and_lookup(self):
        pool = UserPool(self.users)
        self.assertEqual(len(pool), 2)
        self.assertEqual(pool.get_user("user_001"), self.users[0])
        self.assertIsNone(pool.get_user("user_999"))

    def test_accepts_none(self):
        pool = UserPool()
        self.assertEqual(len(pool), 0)

    def test_duplicate_ids_rejected(self):
        with self.assertRaises(ValueError):
            UserPool([
                User(user_id="user_001", device="Android"),
                User(user_id="user_001", device="iOS"),
            ])

    def test_empty_pool_random_access_raises(self):
        pool = UserPool()
        with self.assertRaises(ValueError):
            pool.get_random_user()
        with self.assertRaises(ValueError):
            pool.get_user_id()

    def test_random_user_and_id_are_in_pool(self):
        pool = UserPool(self.users)
        self.assertIn(pool.get_random_user(), self.users)
        self.assertIn(pool.get_user_id(), {"user_001", "user_002"})

    def test_seeded_pool_is_deterministic(self):
        results_a = [
            UserPool(self.users, seed=42).get_random_user().user_id
            for _ in range(5)
        ]
        results_b = [
            UserPool(self.users, seed=42).get_random_user().user_id
            for _ in range(5)
        ]
        self.assertEqual(results_a, results_b)


if __name__ == "__main__":
    unittest.main()
