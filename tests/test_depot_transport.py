import unittest

import pandas as pd

import depot_transport as T


def po(rows):
    base = dict(tab="01", row=1, dest="ยางตลาด", depot="IR ระยอง", unallocated=False)
    return pd.DataFrame([dict(base, **r) for r in rows])


class TestTransport(unittest.TestCase):
    def test_typical_and_range_same_day(self):
        t = T.from_po(po([dict(date="2026-11-01", row=1, transport=0.75), dict(date="2026-11-01", row=2, transport=0.75),
                          dict(date="2026-11-01", row=3, transport=0.63)]))
        r = t.iloc[0]
        self.assertEqual((r.rate_typical, r.rate_min, r.rate_max, r.trips), (0.75, 0.63, 0.75, 3))

    def test_multi_fuel_trip_counted_once_and_zero_width_name(self):
        t = T.from_po(po([dict(date="2026-11-01", row=1, transport=0.8, depot="IR\u200b ระยอง"),
                          dict(date="2026-11-01", row=1, transport=0.8, depot="IR\u200b ระยอง")]))
        self.assertEqual(len(t), 1)
        self.assertEqual(t.iloc[0].trips, 1)
        self.assertEqual(t.iloc[0].depot, "IR ระยอง")

    def test_rate_on_uses_latest_known_and_manual_wins(self):
        t = T.from_po(po([dict(date="2026-11-01", row=1, transport=0.63), dict(date="2026-11-10", row=2, transport=0.75)]))
        self.assertEqual(T.rate_on(t, "IR ระยอง", "2026-11-05"), 0.63)
        self.assertEqual(T.rate_on(t, "IR ระยอง", "2026-10-01"), 0.63)          # ก่อนข้อมูลแรก -> ค่าแรกสุด
        self.assertIsNone(T.rate_on(t, "ไม่มีคลังนี้", "2026-11-05"))
        m = pd.DataFrame([dict(dest="ยางตลาด", depot="IR ระยอง", effective_from="2026-11-10", rate_thb_per_l=0.9)])
        t2 = T.with_manual(t, m)
        self.assertEqual(T.rate_on(t2, "IR ระยอง", "2026-11-12"), 0.9)
        self.assertEqual(len(t2), 2)

    def test_fill_transport_only_missing(self):
        t = T.from_po(po([dict(date="2026-11-01", row=1, transport=0.63)]))
        p = po([dict(date="2026-11-05", row=9, transport=float("nan")), dict(date="2026-11-05", row=10, transport=0.7)])
        p["date"] = pd.to_datetime(p["date"])
        self.assertEqual(list(T.fill_transport(p, t)), [0.63, 0.7])


if __name__ == "__main__":
    unittest.main()
