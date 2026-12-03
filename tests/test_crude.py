"""เงา 48 ชม. + น้ำมันดิบ (crude.py ; เจ้าของระบบ 3/12/2026)"""
import unittest
from unittest import mock

import numpy as np
import pandas as pd

import crude as C


def _hourly(day, p14, p19):
    idx = pd.to_datetime([f"{day} {h:02d}:00" for h in range(10, 21)])
    v = [p14 if h <= 14 else p19 for h in range(10, 21)]
    return pd.Series(v, index=idx, dtype=float)


class CrudeTest(unittest.TestCase):
    def test_after_move_uses_14_and_19_bars_of_same_day(self):
        h = _hourly("2026-12-03", 80.0, 82.0)
        self.assertAlmostEqual(C.after_move(h, "2026-12-03"), 2.5)
        self.assertEqual(C.after_move(h, "2026-12-04"), 0.0)                    # ไม่มีแท่งของวันนั้น

    def test_daily_changes_only_known_closes(self):
        d = pd.Series([100, 101, 102, 103, 104, 105, 106.0], index=pd.date_range("2026-11-25", periods=7))   # วันซื้อขายสหรัฐ 25/11–1/12
        r1, r2, r5 = C.daily_changes(d, "2026-12-01")                          # ใช้ได้ถึง 30/11 (105)
        self.assertAlmostEqual(r1, 100 * (105 / 104 - 1))
        self.assertAlmostEqual(r5, 100 * (105 / 100 - 1))
        self.assertEqual(C.daily_changes(d, "2026-12-20"), [0.0, 0.0, 0.0])    # เก่าเกิน

    def test_shadow_only_for_2030_and_known_fuels(self):
        m = {"B7_H48": {k: {"w": [0.0] * 10, "b": 0.0, "mu": [0.0] * 10, "sd": [1.0] * 10} for k in ("r10", "f10", "r40", "f40")}}
        with mock.patch.object(C, "live_features", return_value=np.zeros(7)):
            s = C.shadow(m, "B7", np.zeros(3), pd.Timestamp("2026-12-03 20:30"))
            self.assertIn(s["tier"], ("UP_STRONG", "UP", "UNCLEAR", "DOWN", "DOWN_STRONG"))
            self.assertIsNone(C.shadow(m, "B7", np.zeros(3), pd.Timestamp("2026-12-03 15:30")))
            self.assertIsNone(C.shadow(m, "G95", np.zeros(3), pd.Timestamp("2026-12-03 20:30")))
        with mock.patch.object(C, "live_features", return_value=None):
            self.assertIsNone(C.shadow(m, "B7", np.zeros(3), pd.Timestamp("2026-12-03 20:30")))

    def test_parse_chart(self):
        js = {"chart": {"result": [{"timestamp": [1764720000, 1764723600], "indicators": {"quote": [{"close": [80.0, None]}]}}]}}
        s = C.parse_chart(js, daily=False)
        self.assertEqual(len(s), 1)
        self.assertEqual(s.index[0].hour, (pd.Timestamp(1764720000, unit="s", tz="UTC").tz_convert("Asia/Bangkok")).hour)


if __name__ == "__main__":
    unittest.main()
