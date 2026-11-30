"""Курсор списку (О1.5) і відбиток тіла запиту для ідемпотентності (О2.2): чисті функції без бази."""

import unittest
from datetime import UTC, datetime

from dispatch.domain import cursor
from dispatch.domain.errors import BadCursor, IdempotencyKeyInvalid, IdempotencyKeyRequired
from dispatch.services.idempotency import fingerprint, require_key


class Cursor(unittest.TestCase):
    def test_roundtrip(self):
        moment = datetime(2026, 11, 19, 12, 0, 0, 123456, tzinfo=UTC)
        self.assertEqual(cursor.decode(cursor.encode(moment, "abc")), (moment, "abc"))

    def test_damaged_cursor(self):
        for bad in ("???", "e30", "bm90LWpzb24"):
            with self.assertRaises(BadCursor):
                cursor.decode(bad)


class Fingerprint(unittest.TestCase):
    def test_field_order_does_not_matter(self):
        self.assertEqual(fingerprint({"a": 1, "b": 2}), fingerprint({"b": 2, "a": 1}))

    def test_other_body_other_fingerprint(self):
        self.assertNotEqual(fingerprint({"kits": 1}), fingerprint({"kits": 2}))

    def test_key_rules(self):
        self.assertEqual(require_key("abcdefgh"), "abcdefgh")
        with self.assertRaises(IdempotencyKeyRequired):
            require_key(None)
        with self.assertRaises(IdempotencyKeyInvalid):
            require_key("short")


if __name__ == "__main__":
    unittest.main()
