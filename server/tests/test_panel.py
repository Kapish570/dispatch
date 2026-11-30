"""DPC ЛР5: пакетний розрахунок панелі за правилом картки (без бази): межі [початок, кінець), останній статус,
дублі за event_id, подія tick не рахується."""

import unittest

from dispatch.services.panel import batch


def ev(eid, request, status, time, district="d"):
    return {"event_id": eid, "request_id": request, "status": status, "event_time": time, "district": district}


class Batch(unittest.TestCase):
    def test_event_on_boundary_belongs_to_next_window(self):
        rows = batch(
            [
                ev("1", "r1", "accepted", "2026-11-01T08:14:59.999Z"),
                ev("2", "r2", "accepted", "2026-11-01T08:15:00.000Z"),
            ]
        )
        self.assertEqual([(r["boundary"][11:16], r["in_work"]) for r in rows], [("08:15", 1), ("08:30", 2)])

    def test_last_status_before_boundary_and_state_carries_over(self):
        rows = batch(
            [
                ev("1", "r1", "accepted", "2026-11-01T08:01:00Z"),
                ev("2", "r2", "accepted", "2026-11-01T08:02:00Z"),
                ev("3", "r1", "done", "2026-11-01T08:20:00Z"),
                ev("4", "r2", "accepted", "2026-11-01T08:21:00Z"),
            ]
        )
        self.assertEqual([r["in_work"] for r in rows], [2, 1])  # r2 лишається в роботі в новому інтервалі

    def test_duplicates_and_tick_ignored(self):
        events = [ev("1", "r1", "accepted", "2026-11-01T08:01:00Z")] * 3 + [
            ev("t", "tick", "tick", "2026-11-01T09:00:00Z")
        ]
        self.assertEqual([r["in_work"] for r in batch(events)], [1])


if __name__ == "__main__":
    unittest.main()
