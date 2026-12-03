"""ข้อมูลตลาดประกอบในการ์ด forecast (market_context ; เจ้าของระบบ 3/12/2026)"""
import os
import sys
import unittest

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import market_context as MC  # noqa: E402


def _fund():
    f = pd.DataFrame([["2026-12-02", "19:45", "203", "2026-12-03", -0.75, -1.42, 2.92, 2.87]],
                     columns=["msg_date", "msg_time", "issue_no", "effective_date", "diesel_old", "diesel_new", "benzene_old", "benzene_new"])
    f["ts"] = pd.to_datetime(f.msg_date + " " + f.msg_time)
    return f


class MarketContextTest(unittest.TestCase):
    def test_fund_wording(self):
        self.assertEqual(MC.fund_line(_fund(), "B7", "2026-12-02 20:45"),
                         "กองทุนดีเซล ฉบับ 203 (มีผล 03/12): ชดเชยเพิ่มขึ้น 0.67 บาท (-0.75 → -1.42) → ช่วยกดราคา")
        self.assertIn("เก็บเข้ากองทุนลดลง 0.05 บาท", MC.fund_line(_fund(), "G95", "2026-12-02 20:45"))
        self.assertIsNone(MC.fund_line(_fund(), "B7", "2026-12-02 19:00"))                 # ยังไม่ประกาศ ณ เวลานั้น

    def test_mops_last_two(self):
        m = pd.DataFrame([["2026-12-01", 1.10, 1.72], ["2026-12-02", 5.00, 3.83]], columns=["mops_date", "g95_chg", "diesel_chg"])
        m["ts"] = pd.to_datetime(m.mops_date) + pd.Timedelta(hours=19)
        self.assertEqual(MC.mops_line(m, "B7", "2026-12-02 20:45"), "MOPS ปิด 02/12 +3.83 · 01/12 +1.72 USD/bbl → ต้นทุนขึ้น")

    def test_crude_prefers_crudelog(self):
        c = pd.DataFrame([["2026-11-30", -0.68, 0.22], ["2026-12-01", 4.01, 4.35]], columns=["mops_date", "nymex_chg", "brent_chg"])
        line = MC.crude_line({"w": pd.Series([1.0, 2.0, 3.0], index=pd.date_range("2026-11-28", periods=3))}, "2026-12-02", c)
        self.assertEqual(line, "WTI 01/12 +4.01 · 30/11 -0.68 | Brent 01/12 +4.35 · 30/11 +0.22 USD/bbl (มักเห็นผลในราคาไทยราว 2 วัน)")

    def test_mm_vs_median(self):
        days = pd.date_range("2026-10-01", periods=31)
        mm = [3.35] * 30 + [3.06]
        e = pd.DataFrame({"Date": days, "Oil Type": "GASOHOL95 E10", "MarketingMargin": mm, "Source": "FRESH"})
        self.assertIn("ต่ำกว่าค่ากลาง 0.29 → มีแรงกดดันให้ปลีกขึ้น", MC.mm_line(e, "G95", "2026-11-05"))

    def test_build_skips_failures(self):
        class T:
            fund = _fund()
            mops_close = None
        out = MC.build(T(), pd.Timestamp("2026-12-02 20:45"))
        self.assertEqual(out["shared"], [])
        self.assertEqual(len(out["B7"]["jobber"]), 1)


if __name__ == "__main__":
    unittest.main()
