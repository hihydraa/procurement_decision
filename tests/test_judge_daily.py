import unittest
import pandas as pd
import export_prices as E
import judge_daily as J

A = J.assumption_defaults({"internal": {"DIESEL_mid": 0.0}, "ub": {"G95": 65000, "G91": 65000, "DIESEL": 65000}})
AVG = {"G95": 10000.0, "G91": 10000.0, "DIESEL": 10000.0}
W = {"G95": 1 / 3, "G91": 1 / 3, "DIESEL": 1 / 3}
T0 = {"G95": 36.0, "G91": 36.0, "DIESEL": 36.0}


def up(x):
    return {f: v + x for f, v in T0.items()}


def stock(days):
    return {f: days * 10000.0 for f in J.FUELS}


class TestJudge(unittest.TestCase):
    def test_up_and_bought_is_good(self):
        r = J.judge(stock(5), AVG, T0, up(1.0), W, {"G95": 45000.0}, A)
        self.assertEqual(r["cls"], "good")
        self.assertEqual(r["thb"], 45000)          # Lt x D

    def test_up_and_not_bought_is_miss(self):
        r = J.judge(stock(5), AVG, T0, up(1.0), W, {}, A)
        self.assertEqual(r["cls"], "bad")
        self.assertLess(r["thb"], 0)

    def test_up_but_tank_full_is_neutral(self):
        full = {f: 64000.0 for f in J.FUELS}
        r = J.judge(full, AVG, T0, up(1.0), W, {}, A)
        self.assertEqual(r["cls"], "mid")
        self.assertIn("ถังรับรถไม่ได้", r["tag"])

    def test_down_can_wait_no_buy_is_good(self):
        r = J.judge(stock(5), AVG, T0, up(-1.0), W, {}, A)
        self.assertEqual((r["cls"], r["can_wait"]), ("good", True))

    def test_down_bought_when_could_wait_is_early(self):
        r = J.judge(stock(5), AVG, T0, up(-1.0), W, {"G95": 20000.0}, A)
        self.assertEqual(r["cls"], "warn")
        self.assertEqual(r["thb"], -20000)

    def test_exec_component_and_forced_liters(self):
        low = {f: 15000.0 for f in J.FUELS}                      # ต้องซื้อ ; ราคาลง ; ซื้อ 1 เทรลเลอร์พอดี = ทั้งหมดเป็นลิตรจำเป็น
        paid = {"G95": T0["G95"] + 0.20}                        # จ่ายแพงกว่าต่ำสุดวันนั้น 0.20
        r = J.judge(low, AVG, T0, up(-1.0), W, {"G95": 42000.0}, A, paid)
        self.assertEqual(r["thb_timing"], 0)                    # ลิตรจำเป็น ไม่มีจังหวะ
        self.assertEqual(r["thb_exec"], -8400)                  # -0.20 x 42,000
        self.assertEqual(r["thb"], -8400)

    def test_exec_adds_transport_difference_of_lowest_depot(self):
        # ตัวอย่างจากผู้ใช้: ซื้อ นครหลวง (ขนส่ง 0.63) ; ราคาต่ำสุดมาจากระยอง (ขนส่ง 0.80) -> ส่วนต่างหดลง (0.80-0.63) x ลิตร
        low = {f: 15000.0 for f in J.FUELS}
        paid = {"G95": T0["G95"] + 0.44}
        r = J.judge(low, AVG, T0, up(-1.0), W, {"G95": 42000.0}, A, paid, {"G95": 0.17})
        self.assertEqual(r["thb_exec_tr"], 7140)                 # 0.17 x 42,000
        self.assertEqual(r["thb_exec"], round(-0.44 * 42000 + 7140))

    def test_two_trailers_when_forced_one_is_too_much(self):
        low = {f: 15000.0 for f in J.FUELS}
        r = J.judge(low, AVG, T0, up(-1.0), W, {"G95": 84000.0}, A, {})
        self.assertIn("ส่งมากไป", r["tag"])
        self.assertEqual(r["thb_timing"], -42000)               # ส่วนเกิน 42,000 x ราคาลง 1.0

    def test_need_but_room_less_than_trailer(self):
        full = {f: 28000.0 for f in J.FUELS}
        tight = dict(A, tank={"G95": 29000, "G91": 29000, "DIESEL": 29000})
        avg = {f: 20000.0 for f in J.FUELS}
        r = J.judge(full, avg, T0, up(-1.0), W, {}, tight)
        self.assertEqual(r["possible_l"], 0)
        self.assertIn("ถังรับเทรลเลอร์ไม่ได้", r["tag"])

    def test_down_but_must_buy_and_did_not(self):
        low = {f: 15000.0 for f in J.FUELS}
        r = J.judge(low, AVG, T0, up(-1.0), W, {}, A)
        self.assertEqual(r["cls"], "bad")
        self.assertIn("เสี่ยงขาดของ", r["tag"])
        self.assertEqual(r["thb"], 0)

    def test_down_and_must_buy_small_is_fine(self):
        low = {f: 15000.0 for f in J.FUELS}        # หลังขายพรุ่งนี้เหลือ 0.5 วัน < ขั้นต่ำ 1 วัน
        r = J.judge(low, AVG, T0, up(-1.0), W, {"G95": 16000.0}, A)
        self.assertFalse(r["can_wait"])
        self.assertEqual(r["cls"], "good")

    def test_flat_price_and_missing_price(self):
        self.assertEqual(J.judge(stock(5), AVG, T0, up(0.01), W, {}, A)["cls"], "mid")
        r = J.judge(stock(5), AVG, T0, {"G95": None, "G91": None, "DIESEL": None}, W, {}, A)
        self.assertIsNone(r["d_price"])


class TestDailyClose(unittest.TestCase):
    def test_last_record_of_day_and_mapping(self):
        rows = [dict(date="2026-09-23", fuel_type="B7", min_price="37.0", computed_at="2026-09-23 10:00:00"),
                dict(date="2026-09-23", fuel_type="B7", min_price="36.5", computed_at="2026-09-23 17:08:00"),
                dict(date="2026-09-23", fuel_type="G95", min_price="x", computed_at="2026-09-23 17:08:00"),
                dict(date=46289, fuel_type="G91", min_price=36.3, computed_at="2026-09-24 09:00:00")]
        out = {(r["date"], r["fuel"]): r for r in E.daily_close(rows)}
        self.assertEqual(out[("2026-09-23", "DIESEL")]["close_price"], 36.5)
        self.assertEqual(out[("2026-09-23", "DIESEL")]["day_high"], 37.0)
        self.assertNotIn(("2026-09-23", "G95"), out)            # ราคาอ่านไม่ได้ ข้าม
        self.assertEqual(E.norm_date(46289), "2026-09-24")


class TestCloseWho(unittest.TestCase):
    def test_close_record_carries_depot(self):
        rows = [dict(date="2026-10-01", fuel_type="G95", min_price="36.5", computed_at="2026-10-01 10:00:00", jobber="ต้องบุญ", provider="ไออาร์", warehouse_name="ระยอง"),
                dict(date="2026-10-01", fuel_type="G95", min_price="36.2", computed_at="2026-10-01 17:00:00", jobber="ศรีพลัง", provider="บางจาก", warehouse_name="บางปะอิน")]
        r = E.daily_close(rows)[0]
        self.assertEqual((r["close_price"], r["close_jobber"], r["close_provider"], r["close_warehouse"]), (36.2, "ศรีพลัง", "บางจาก", "บางปะอิน"))


class TestBuildDepots(unittest.TestCase):
    def test_canon_and_lookup_fallback(self):
        import depot_transport as T
        self.assertEqual(T.canon_depot("สตาร์ฟูเอลส์ (ดาว) ระยอง"), "ดาว ระยอง")
        tbl = pd.DataFrame([dict(dest="ยางตลาด", depot="ไออาร์ ระยอง", depot_key="ไออาร์ ระยอง", date="2026-11-01", rate_typical=0.8,
                                 rate_min=0.8, rate_max=0.8, trips=1, source="PO")])
        self.assertEqual(T.rate_lookup(tbl, "ไออาร์ ระยอง", "2026-11-05"), (0.8, "exact"))
        self.assertEqual(T.rate_lookup(tbl, "สตาร์ฟูเอลส์ (ดาว) ระยอง", "2026-11-05"), (0.8, "warehouse"))   # ผู้ให้บริการอื่น คลังที่ตั้งเดียวกัน
        self.assertEqual(T.rate_lookup(tbl, "บางจาก พิจิตร", "2026-11-05"), (None, None))


class TestBuild(unittest.TestCase):
    def test_build_end_to_end_small(self):
        days = pd.date_range("2026-10-01", "2026-10-20")
        sales = pd.DataFrame([{"date": d.date().isoformat(), "fuel": f, "liters": 10000.0} for d in days for f in J.FUELS])
        stock_ = pd.DataFrame([{"date": d.date().isoformat(), "fuel": f, "opening_est": 50000.0} for d in days for f in J.FUELS])
        po = pd.DataFrame([dict(date="2026-10-15", tab="15", row=3, fuel="G95", dest="ยางตลาด", dest_l=45000.0, counts_as_purchase=True,
                                unallocated=False, source_kind="คลัง/jobber")])
        prices = pd.DataFrame([{"date": d.date().isoformat(), "fuel": f, "close_price": 36.0 + (1.0 if d >= pd.Timestamp("2026-10-16") else 0.0), "day_low": 0, "day_high": 0, "records": 1}
                               for d in days for f in J.FUELS])
        out = J.build(sales, stock_, po, prices, dict(A, internal={"DIESEL_mid": 0.0}))
        r = out[out.date == "2026-10-15"].iloc[0]
        self.assertEqual(r.cls, "good")
        self.assertEqual(r.depot_l, 45000)
        self.assertEqual(r.trips, 1)
        self.assertNotIn("2026-10-20", set(out.date))          # วันสุดท้ายไม่มีวันถัดไป

    def test_build_depot_columns_and_transport_adjustment(self):
        days = pd.date_range("2026-10-01", "2026-10-20")
        sales = pd.DataFrame([{"date": d.date().isoformat(), "fuel": f, "liters": 10000.0} for d in days for f in J.FUELS])
        stock_ = pd.DataFrame([{"date": d.date().isoformat(), "fuel": f, "opening_est": 50000.0} for d in days for f in J.FUELS])
        po = pd.DataFrame([dict(date="2026-10-15", tab="15", row=3, fuel="G95", dest="ยางตลาด", dest_l=42000.0, counts_as_purchase=True,
                                unallocated=False, source_kind="คลัง/jobber", depot="IR นครหลวง", price=35.5, transport=0.63)])
        px = []
        for d in days:
            for f in J.FUELS:
                px.append({"date": d.date().isoformat(), "fuel": f, "close_price": 36.0, "day_low": 0, "day_high": 0, "records": 1,
                           "close_jobber": "ศรีพลัง" if f == "G95" else "ต้องบุญ", "close_provider": "ไออาร์", "close_warehouse": "ระยอง"})
        tbl = pd.DataFrame([dict(dest="ยางตลาด", depot="ไออาร์ ระยอง", depot_key="ไออาร์ ระยอง", date="2026-10-01", rate_typical=0.8, rate_min=0.8,
                                 rate_max=0.8, trips=1, source="PO")])
        out = J.build(sales, stock_, po, pd.DataFrame(px), dict(A, internal={"DIESEL_mid": 0.0}), tbl)
        r = out[out.date == "2026-10-15"].iloc[0]
        self.assertEqual(r.po_depot, "ไออาร์ นครหลวง")
        self.assertIn("ไออาร์ ระยอง", r.low_depot)
        self.assertIn("(ศรีพลัง)", r.low_depot)                   # คลังต่ำสุดของ G95 มาจาก jobber อื่น
        self.assertEqual(r.thb_exec_tr, round((0.80 - 0.63) * 42000))
        self.assertEqual(r.thb_exec, round((36.0 - 35.5) * 42000 + (0.80 - 0.63) * 42000))


if __name__ == "__main__":
    unittest.main()
