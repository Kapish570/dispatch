"""ЛР2 DPC: поділ діапазону, збіжність і порядок точності методів (без процесів і бази)."""

import itertools
import math
import unittest

from dispatch.domain import integral


def error(method: str, n: int) -> float:
    total = integral.part_sum(0.0, 12.0, n, 0, n, method, "sequential", "local")
    return abs(total - integral.reference(0.0, 12.0))


class Split(unittest.TestCase):
    def test_parts_cover_range_without_gaps(self):
        for n, parts in ((10, 3), (7, 4), (1_000_003, 4)):
            ranges = integral.split(n, parts)
            self.assertEqual(ranges[0][0], 0)
            self.assertEqual(ranges[-1][1], n)
            self.assertTrue(all(a[1] == b[0] for a, b in itertools.pairwise(ranges)))


class Accuracy(unittest.TestCase):
    def test_midpoint_and_trapezoid_second_order(self):
        for method in ("midpoint", "trapezoid"):
            self.assertAlmostEqual(error(method, 100) / error(method, 200), 4.0, delta=0.1)

    def test_simpson_fourth_order(self):
        self.assertAlmostEqual(error("simpson", 25) / error("simpson", 50), 16.0, delta=0.5)

    def test_within_tolerance_for_large_n(self):
        self.assertLess(error("midpoint", 1_000_000), 1e-6)

    def test_reference_value(self):
        self.assertTrue(math.isclose(integral.reference(0.0, 12.0), 327.0318500003, rel_tol=1e-12))


if __name__ == "__main__":
    unittest.main()
