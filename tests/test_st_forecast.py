import unittest
import numpy as np
import pandas as pd
import st_forecast as F


def series(n=90, sun=100.0, other=1000.0, start="2026-01-05"):
    idx = pd.date_range(start, periods=n)
    return pd.Series([sun if t.dayofweek == 6 else other for t in idx], index=idx, dtype=float)


class TestForecast(unittest.TestCase):
    def test_weekday_pattern_recovered(self):
        s = series()
        sun = pd.Timestamp("2026-04-12")
        mon = pd.Timestamp("2026-04-13")
        for m in F.MODELS:
            self.assertAlmostEqual(F.predict(s, sun, m), 100, delta=1)
            self.assertAlmostEqual(F.predict(s, mon, m), 1000, delta=1)

    def test_no_leakage(self):
        s = series()
        t = pd.Timestamp("2026-03-10")
        a = F.predict(s, t, "ensemble")
        s2 = s.copy()
        s2[s2.index >= t] = 999999          # อนาคตเปลี่ยน ผลต้องไม่เปลี่ยน
        self.assertEqual(a, F.predict(s2, t, "ensemble"))

    def test_event_period_masked(self):
        d = pd.DataFrame({f: series() for f in F.FUELS})
        ev = (pd.Timestamp("2026-02-01"), pd.Timestamp("2026-02-10"))
        m = F.mask_event(d, ev)
        self.assertTrue(m.loc[ev[0]:ev[1]].isna().all().all())
        self.assertFalse(d.loc[ev[0]:ev[1]].isna().any().any())     # ต้นฉบับไม่ถูกแก้

    def test_lvl14_follows_level_shift(self):
        s = series()
        s[s.index >= "2026-03-20"] *= 5     # ยอดโตเร็ว
        t = pd.Timestamp("2026-04-06")
        self.assertGreater(F.predict(s, t, "lvl14"), F.predict(s, t, "lvl_dow"))


if __name__ == "__main__":
    unittest.main()
