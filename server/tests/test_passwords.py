"""Web О3.1: хеш пароля PBKDF2 (формат тестових даних 004_seed.sql)."""

import unittest

from dispatch.domain.passwords import hash_password, verify


class Passwords(unittest.TestCase):
    def test_roundtrip_and_wrong_password(self):
        stored = hash_password("secret-pass", iterations=1000)
        self.assertTrue(verify("secret-pass", stored))
        self.assertFalse(verify("other", stored))
        self.assertFalse(verify("secret-pass", "md5$abc"))

    def test_seed_hash(self):
        seed = "pbkdf2_sha256$200000$Cf0ghgejdBsjO4fjsU+rzQ==$2vRR4luE7PbMrSc6L0KjDPAyTBkIFeLqLaz6ruYmdvs="
        self.assertTrue(verify("applicant1-pass", seed))


if __name__ == "__main__":
    unittest.main()
