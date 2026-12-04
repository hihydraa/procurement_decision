import unittest

import pandas as pd

import export_depot_prices as X
import judge_daily as J


def frame(rows):
    return pd.DataFrame(rows, columns=["jobber", "provider", "warehouse", "fuel", "price", "effective"])


class TestDepotClose(unittest.TestCase):
    def test_carry_forward_end_of_day_and_stale(self):
        df = frame([("ต้องบุญ", "ไออาร์", "ระยอง", "B7", 38.0, "2026-10-01 08:00"),
                    ("ต้องบุญ", "ไออาร์", "ระยอง", "B7", 38.5, "2026-10-03 10:00"),
                    ("ต้องบุญ", "ไออาร์", "ระยอง", "B7", 39.0, "2026-10-03 23:30"),
                    ("ต้องบุญ", "ไออาร์", "ระยอง", "B7", 40.0, "2026-10-04 00:00"),     # วันถัดไป
                    ("ต้องบุญ", "ไออาร์", "ระยอง", "B20", 33.0, "2026-10-01 08:00")])  # ชนิดที่ไม่ใช้
        out = X.daily_depot_close(df, start="2026-10-01")
        px = out.set_index("date").price
        self.assertEqual(px["2026-10-01"], 38.0)
        self.assertEqual(px["2026-10-02"], 38.0)                    # ราคาอยู่ต่อจนกว่าจะประกาศใหม่
        self.assertEqual(px["2026-10-03"], 39.0)                    # ประกาศล่าสุดก่อน 24:00
        self.assertEqual(px["2026-10-04"], 40.0)
        self.assertTrue((out.fuel == "DIESEL").all())
        self.assertEqual(out.depot_key.iloc[0], "ไออาร์ ระยอง")

    def test_stale_dropped(self):
        df = frame([("ต้องบุญ", "ไออาร์", "ระยอง", "G95", 36.0, "2026-10-01 08:00"), ("ต้องบุญ", "ดาว", "สระบุรี", "G95", 36.1, "2026-10-30 08:00")])
        out = X.daily_depot_close(df, start="2026-10-20")
        self.assertNotIn("ไออาร์ ระยอง", set(out[out.date == "2026-10-30"].depot_key))   # เก่ากว่า 14 วัน
        self.assertIn("ดาว สระบุรี", set(out[out.date == "2026-10-30"].depot_key))


    def test_peer_stale_dropped(self):
        df = frame([("ต้องบุญ", "บางจาก", "บางปะอิน", "G95", 35.1, "2026-11-21 15:00"),      # เงียบไป 10 วัน
                    ("ต้องบุญ", "ไออาร์", "ระยอง", "G95", 36.7, "2026-12-01 16:00"),
                    ("ต้องบุญ", "ดาว", "สระบุรี", "G95", 36.9, "2026-11-29 09:00"),          # เก่ากว่าล่าสุด < 3 วัน ยังใช้
                    ("ศรีพลัง", "ไออาร์", "ชุมพร", "G95", 36.0, "2026-11-21 15:00")])         # jobber อื่น เทียบกับพวกเดียวกันเอง
        out = X.daily_depot_close(df, start="2026-12-01")
        keys = set(out[out.date == "2026-12-01"].depot_key)
        self.assertEqual(keys, {"ไออาร์ ระยอง", "ดาว สระบุรี", "ไออาร์ ชุมพร"})


class TestBench(unittest.TestCase):
    TBL = pd.DataFrame([
        dict(dest="ยางตลาด", depot="ไออาร์ ระยอง", depot_key="ไออาร์ ระยอง", date="2026-10-01", rate_typical=0.80, rate_min=0.8, rate_max=0.8, trips=1, source="PO"),
        dict(dest="ยางตลาด", depot="ไออาร์ นครหลวง", depot_key="ไออาร์ นครหลวง", date="2026-10-01", rate_typical=0.63, rate_min=0.63, rate_max=0.63, trips=1, source="PO")])

    def px(self, rows):
        return pd.DataFrame(rows, columns=["date", "fuel", "jobber", "provider", "warehouse", "depot_key", "price", "effective"])

    def test_picks_lowest_delivered_among_known_depots_and_own_jobber(self):
        d = pd.Timestamp("2026-10-10")
        px = self.px([("2026-10-10", "G95", "ต้องบุญ", "ไออาร์", "ระยอง", "ไออาร์ ระยอง", 36.00, ""),          # ส่งถึง 36.80
                      ("2026-10-10", "G95", "ต้องบุญ", "ไออาร์", "นครหลวง", "ไออาร์ นครหลวง", 36.10, ""),      # ส่งถึง 36.73 <- ต่ำสุด
                      ("2026-10-10", "G95", "ศรีพลัง", "บางจาก", "บางปะอิน", "บางจาก บางปะอิน", 35.00, ""),     # คนละ jobber
                      ("2026-10-10", "G95", "ต้องบุญ", "บางจาก", "พิจิตร", "บางจาก พิจิตร", 34.00, "")])        # ไม่รู้ค่าขนส่ง
        r = J.pick_bench(px, self.TBL, d, ["ต้องบุญ"], "G95")
        self.assertEqual(r, (36.10, 0.63, "ไออาร์ นครหลวง", "exact"))
        self.assertIsNone(J.pick_bench(px, self.TBL, d, ["ต้องบุญ"], "G91"))
        self.assertIsNone(J.pick_bench(None, self.TBL, d, ["ต้องบุญ"], "G95"))

    def test_warehouse_fallback_marked(self):
        d = pd.Timestamp("2026-10-10")
        px = self.px([("2026-10-10", "G95", "ต้องบุญ", "ดาว", "ระยอง", "ดาว ระยอง", 35.9, "")])
        r = J.pick_bench(px, self.TBL, d, ["ต้องบุญ"], "G95")
        self.assertEqual((r[2], r[3]), ("ดาว ระยอง", "warehouse"))

    def test_build_uses_depot_bench(self):
        days = pd.date_range("2026-10-01", "2026-10-20")
        sales = pd.DataFrame([{"date": x.date().isoformat(), "fuel": f, "liters": 10000.0} for x in days for f in J.FUELS])
        stock_ = pd.DataFrame([{"date": x.date().isoformat(), "fuel": f, "opening_est": 50000.0} for x in days for f in J.FUELS])
        po = pd.DataFrame([dict(date="2026-10-15", tab="15", row=3, fuel="G95", dest="ยางตลาด", dest_l=42000.0, counts_as_purchase=True, unallocated=False,
                                source_kind="คลัง/jobber", depot="ไออาร์ นครหลวง", price=36.00, transport=0.63)])
        prices = pd.DataFrame([{"date": x.date().isoformat(), "fuel": f, "close_price": 30.0, "day_low": 0, "day_high": 0, "records": 1}
                               for x in days for f in J.FUELS])     # ราคาต่ำสุดตลาดรวม (ต่ำเกินจริง) ต้องไม่ถูกใช้เมื่อมีฐานรายคลัง
        px = self.px([("2026-10-15", "G95", "ต้องบุญ", "ไออาร์", "ระยอง", "ไออาร์ ระยอง", 35.50, "")])        # ส่งถึง 36.30
        a = dict(J.assumption_defaults({"internal": {"DIESEL_mid": 0.0}, "ub": {}, "tank": {"G95": 65000, "G91": 65000, "DIESEL": 65000}}))
        out = J.build(sales, stock_, po, prices, a, self.TBL, px)
        r = out[out.date == "2026-10-15"].iloc[0]
        self.assertEqual(r.low_depot, "ไออาร์ ระยอง")
        # ฐาน 35.50+0.80 เทียบ PO 36.00+0.63 -> ลิตรละ -0.33 ; ส่วนต่างขนส่งลิตรละ +0.17
        self.assertEqual(r.thb_exec, round((35.50 - 36.00) * 42000 + (0.80 - 0.63) * 42000))
        self.assertEqual(r.thb_exec_tr, round(0.17 * 42000))


if __name__ == "__main__":
    unittest.main()
