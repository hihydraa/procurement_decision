import unittest
import pandas as pd
import st_stock as S

A = {"arrival_lag_days": 1, "ledger_start": "2026-01-01",
     "internal": {"DIESEL_low": 100.0, "DIESEL_mid": 200.0, "DIESEL_high": 300.0},
     "ub": {"DIESEL": 1e6, "B20": 1e6, "G91": 1e6, "G95": 1e6}, "event": None}


def po(rows):
    base = dict(counts_as_purchase=True, unallocated=False, dest="ยางตลาด")
    return pd.DataFrame([{**base, **r} for r in rows])


def sales(rows):
    return pd.DataFrame(rows, columns=["date", "fuel", "liters"])


class TestStStock(unittest.TestCase):
    def test_arrivals_filters_and_mapping(self):
        p = po([
            dict(date="2026-01-01", fuel="B7", dest_l=1000),
            dict(date="2026-01-01", fuel="E20", dest_l=500),                      # ไม่ขายที่ ST
            dict(date="2026-01-01", fuel="G95", dest_l=700, dest="กระนวน"),        # สาขาอื่น
            dict(date="2026-01-01", fuel="G91", dest_l=800, counts_as_purchase=False),
            dict(date="2026-01-01", fuel="G91", dest_l=900, unallocated=True),
        ])
        a = S.st_arrivals(p, 1)
        self.assertEqual(a.loc[pd.Timestamp("2026-01-02"), "DIESEL"], 1000)
        self.assertEqual(a.sum().sum(), 1000)

    def test_conservation_and_backcast(self):
        p = po([dict(date="2026-01-01", fuel="G95", dest_l=5000)])   # ถึง 2 ม.ค.
        s = sales([("2026-01-01", "G95", 1000), ("2026-01-02", "G95", 2000), ("2026-01-03", "G95", 500)])
        led = S.build_ledger(s, p, pd.Timestamp("2026-01-04"), {"G95": 10000}, A, start="2026-01-01")
        g = led[led.fuel == "G95"].set_index("date").opening_est
        d = pd.Timestamp
        self.assertEqual(g[d("2026-01-04")], 10000)
        # open(d+1)=open(d)+arr-sales
        self.assertEqual(g[d("2026-01-03")], 10000 + 500)
        self.assertEqual(g[d("2026-01-02")], 10500 - 5000 + 2000)
        self.assertEqual(g[d("2026-01-01")], 7500 - 0 + 1000)

    def test_diesel_band_ordered(self):
        s = sales([("2026-01-01", "DIESEL", 100)])
        led = S.build_ledger(s, po([dict(date="2026-01-01", fuel="G95", dest_l=0)]), pd.Timestamp("2026-01-02"), {"DIESEL": 5000}, A, start="2026-01-01")
        r = led[(led.fuel == "DIESEL") & (led.date == "2026-01-01")].iloc[0]
        self.assertEqual((r.opening_low, r.opening_est, r.opening_high), (5200, 5300, 5400))

    def test_forward_roll_after_anchor(self):
        p = po([dict(date="2026-01-03", fuel="G95", dest_l=4000)])      # ถึง 4 ม.ค.
        s = sales([("2026-01-02", "G95", 1000), ("2026-01-03", "G95", 700), ("2026-01-04", "G95", 800), ("2026-01-05", "G95", 600)])
        anchor = {"G95": 10000}
        led = S.build_ledger(s, p, pd.Timestamp("2026-01-03"), anchor, A, start="2026-01-02")
        led = S.finish(S.extend_forward(led, s, p, pd.Timestamp("2026-01-03"), anchor, A), A)
        g = led[led.fuel == "G95"].set_index("date").opening_est
        d = pd.Timestamp
        self.assertEqual(g[d("2026-01-04")], 10000 - 700)                  # ต่อจากวันอ้างอิง
        self.assertEqual(g[d("2026-01-05")], 9300 + 4000 - 800)            # ซื้อ 3 ม.ค. ถึง 4 ม.ค.
        self.assertEqual(g[d("2026-01-06")], 12500 - 600)                  # วันถัดจากวันขายล่าสุด
        self.assertEqual(g.index.max(), d("2026-01-06"))
        self.assertEqual(led[led.fuel == "G95"].date.is_unique, True)

    def test_anchor_sums_tanks_and_trucks(self):
        import tempfile, os
        f = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8")
        f.write("snapshot_date,location,unit,compartment,fuel,liters,capacity_l,note\n"
                "2026-12-04,หลังปั๊ม,tank,1,ดีเซล,100,,\n2026-12-04,MT-1,truck,1,ดีเซล,50,,\n2026-12-04,MT-1,truck,2,G95,7,,\n")
        f.close()
        d, a = S.load_anchor(f.name)
        os.unlink(f.name)
        self.assertEqual(d, pd.Timestamp("2026-12-04"))
        self.assertEqual(a, {"DIESEL": 150, "G95": 7})


if __name__ == "__main__":
    unittest.main()
