import unittest

import po_trips as pt

H = ["สถานที่รับน้ำมัน", "รถ/พขร", "รายการ", "B7", "B20", "91", "95", "E20", "รับจ้างขนส่ง", "ยอดสุทธิ", "ราคาขายตั๋ว", "ผู้ขาย", "หมายเหตุ"]
EMPTY_BLOCK = [H, ["", "", "จ๊อบเปอร์"], ["", "", "จำนวนลิตร", "", "", "", "", "", "  -   ", "  -   "], ["", "", "ราคา/ลิตร"],
               ["", "", "จำนวนเงิน", "  -   "], ["", "", "มุกดาหาร"], ["", "", "ยางตลาด", "", "", "", "", "", "", "", "", "", "ค่าขนส่ง "],
               ["", "", "กระนวน"], ["", "", "วานรนิวาส"], []]

# ข้อมูลจริงจาก PO 2569-12 (ตัดชื่อคนขับ/ทะเบียนออก)
TAB02 = [["วันที่ 02/12/2569"], [], H,
         ["", "", "จ๊อบเปอร์", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด"],
         ["ตั๋วปั๊มยางตลาด", "74", "จำนวนลิตร", "  41,000 ", "", "", "", "", "  -   ", "  41,000 "],
         ["", "", "ราคา/ลิตร", "38.80"],
         ["TPN บ้านไผ่", "x", "จำนวนเงิน", "  1,590,881 "],
         ["", "", "มุกดาหาร", "  20,000 "],
         ["", "", "ยางตลาด", "  21,000 ", "", "", "", "", "", "", "", "", "ค่าขนส่ง 0.24"],
         ["", "", "กระนวน"], ["", "", "วานรนิวาส"]]

TAB01_BLOCK1 = [["วันที่ 01/12/2569"], [], H,
                ["", "", "จ๊อบเปอร์", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด", "ตั๋วปั๊มยางตลาด"],
                ["ตั๋วปั๊มยางตลาด", "T9 (ประเทศไทย)", "จำนวนลิตร", "  8,000 ", "  7,000 ", "", "  4,000 ", "", "  -   ", "  19,000 "],
                ["", "", "ราคา/ลิตร", "38.80", "32.36", "", "36.90"],
                ["TPN บ้านไผ่", "x", "จำนวนเงิน", "  310,416 "],
                ["", "", "มุกดาหาร"],
                ["", "", "ยางตลาด", "  8,000 ", "  7,000 ", "", "  4,000 ", "", "", "", "", "", "ค่าขนส่ง 0.23"],
                ["", "", "กระนวน"], ["", "", "วานรนิวาส"], []]

# แท็บ "04": A1 เป็น 03/12 ; รถ 64 กรอกปลายทางไม่ครบ ; รถ 70/68 ครบ ; บล็อกสุดท้ายว่าง
TAB04 = [["วันที่ 03/12/2569"], [], H,
         ["", "", "จ๊อบเปอร์", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ"],
         ["ต้องบุญ", "64", "จำนวนลิตร", "", "", "  5,000 ", "  40,000 ", "", "  -   ", "  45,000 ", "", "", " ราคาวันที่ 03 โหลดน้ำมันหลังเที่ยงคืน", "", "3/12/69 : ปรับลง 15.40 น.  **ระยอง"],
         ["", "x", "ราคา/ลิตร", "", "", "  36.41 ", "36.56", "", "", "", "", "", "", "", "🚩ไออาร์ - iRPC"],
         ["ไออาร์ ระยอง", "x", "จำนวนเงิน", "  -   ", "  -   ", "  182,050 "],
         ["", "", "มุกดาหาร", "", "", "", "", "", "", "", "", "", "", "", "⛽ : D/G91/G95"],
         ["", "", "ยางตลาด", "", "", "", "", "", "", "", "", "", "ค่าขนส่ง ", "", "ระยอง : 38.60/36.45/36.60"],
         ["", "", "กระนวน"],
         ["", "", "วานรนิวาส", "", "", "", "  14,000 "], [],
         H, ["", "", "จ๊อบเปอร์", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ"],
         ["ต้องบุญ", "70", "จำนวนลิตร", "", "", "  13,000 ", "  32,000 ", "", "  -   ", "  45,000 "],
         ["", "x", "ราคา/ลิตร", "", "", "  36.41 ", "36.56"],
         ["ไออาร์ ระยอง", "x", "จำนวนเงิน"],
         ["", "", "มุกดาหาร"], ["", "", "ยางตลาด"],
         ["", "", "กระนวน", "", "", "  9,000 ", "  14,000 "],
         ["", "", "วานรนิวาส", "", "", "  4,000 ", "  18,000 "], [],
         H, ["", "", "จ๊อบเปอร์", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ"],
         ["ต้องบุญ", "68", "จำนวนลิตร", "  26,000 ", "", "  4,000 ", "  13,000 ", "", "  -   ", "  43,000 "],
         ["", "x", "ราคา/ลิตร", "38.37", "", "  36.31 ", "36.46"],
         ["ไออาร์ ระยอง", "x", "จำนวนเงิน"],
         ["", "", "มุกดาหาร"], ["", "", "ยางตลาด", "", "", "", "", "", "", "", "", "", "ค่าขนส่ง "],
         ["", "", "กระนวน", "  26,000 ", "", "  4,000 ", "  13,000 ", "", "", "", "", "", "ค่าขนส่ง 0.80"],
         ["", "", "วานรนิวาส"], []] + EMPTY_BLOCK

# แท็บ "03ไม่มีซื้อ": มีรายการซื้อจริง B7 28,000 ไม่มีปลายทาง ; G95 14,000 ส่งวานรนิวาสครบ
TAB03 = [["วันที่ 03/12/2569"], [], H,
         ["", "", "จ๊อบเปอร์", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ", "ต้องบุญ"],
         ["ต้องบุญ", "73", "จำนวนลิตร", "  28,000 ", "", "", "  14,000 ", "", "  -   ", "  42,000 "],
         ["", "x", "ราคา/ลิตร", "38.63", "", "", "36.64"],
         ["ดาว ระยอง", "x", "จำนวนเงิน"],
         ["", "", "มุกดาหาร"], ["", "", "ยางตลาด", "", "", "", "", "", "", "", "", "", "ค่าขนส่ง "], ["", "", "กระนวน"],
         ["", "", "วานรนิวาส", "", "", "", "  14,000 "], []] + EMPTY_BLOCK


def by(trips, **kw):
    return [t for t in trips if all(t[k] == v for k, v in kw.items())]


class TestPoTrips(unittest.TestCase):
    def test_split_per_destination_with_freight(self):
        trips, s = pt.parse_tab_trips(TAB02, "2569-12", "02")
        self.assertEqual(s["date"], "2026-12-02")
        self.assertFalse(s["date_conflict"])
        st = by(trips, dest="ยางตลาด")
        self.assertEqual((st[0]["fuel"], st[0]["dest_l"], st[0]["transport"], st[0]["price"]), ("B7", 21000.0, 0.24, 38.80))
        self.assertEqual(by(trips, dest="มุกดาหาร")[0]["dest_l"], 20000.0)
        self.assertTrue(all(t["source_kind"] == "ตั๋วปั๊ม" and not t["unallocated"] for t in trips))

    def test_ticket_pump_trip_to_yangtalat_has_three_fuels(self):
        trips, _ = pt.parse_tab_trips(TAB01_BLOCK1, "2569-12", "01")
        got = {t["fuel"]: (t["dest"], t["dest_l"], t["price"], t["transport"]) for t in trips}
        self.assertEqual(got, {"B7": ("ยางตลาด", 8000.0, 38.80, 0.23), "B20": ("ยางตลาด", 7000.0, 32.36, 0.23),
                               "G95": ("ยางตลาด", 4000.0, 36.90, 0.23)})

    def test_tab_date_from_tab_name_flags_a1_conflict(self):
        trips, s = pt.parse_tab_trips(TAB04, "2569-12", "04")
        self.assertEqual((s["date"], s["date_a1"], s["date_conflict"]), ("2026-12-04", "2026-12-03", True))
        self.assertTrue(all(t["date"] == "2026-12-04" and t["date_conflict"] for t in trips))
        self.assertEqual(s["trips"], 3)             # บล็อกว่างไม่นับ

    def test_unallocated_liters_are_kept_not_dropped(self):
        trips, s = pt.parse_tab_trips(TAB04, "2569-12", "04")
        t64 = by(trips, truck="64")
        self.assertEqual(sum(t["dest_l"] for t in by(t64, fuel="G91")), 5000.0)
        self.assertEqual([t["dest_l"] for t in by(t64, fuel="G91", unallocated=True)], [5000.0])
        self.assertEqual(sorted((t["dest"], t["dest_l"]) for t in by(t64, fuel="G95")),
                         sorted([("วานรนิวาส", 14000.0), (pt.UNALLOCATED, 26000.0)]))
        self.assertEqual(s["unallocated_l"], 31000.0)
        self.assertFalse(by(trips, truck="70", unallocated=True) + by(trips, truck="68", unallocated=True))

    def test_liters_conserved_for_every_trip_and_fuel(self):
        for tab, name in ((TAB02, "02"), (TAB04, "04"), (TAB03, "03ไม่มีซื้อ"), (TAB01_BLOCK1, "01")):
            trips, _ = pt.parse_tab_trips(tab, "2569-12", name)
            keys = {(t["row"], t["fuel"]) for t in trips}
            for row, fuel in keys:
                rows = by(trips, row=row, fuel=fuel)
                self.assertAlmostEqual(sum(t["dest_l"] for t in rows), rows[0]["purchased_l"], msg=(name, row, fuel))

    def test_no_buy_tab_is_kept_but_not_counted_as_purchase(self):
        trips, s = pt.parse_tab_trips(TAB03, "2569-12", "03ไม่มีซื้อ")
        self.assertEqual((s["date"], s["tab_label"], s["date_conflict"]), ("2026-12-03", "ไม่มีซื้อ", False))
        self.assertTrue(trips and all(t["tab_label"] == "ไม่มีซื้อ" and not t["counts_as_purchase"] for t in trips))
        self.assertEqual((s["liters"], s["unallocated_l"], s["excluded_l"]), (0, 0, 42000.0))
        self.assertEqual(by(trips, fuel="B7")[0]["dest"], pt.UNALLOCATED)
        self.assertEqual((by(trips, fuel="G95")[0]["dest"], by(trips, fuel="G95")[0]["dest_l"]), ("วานรนิวาส", 14000.0))

    def test_normal_tabs_count_as_purchase(self):
        for tab, name in ((TAB02, "02"), (TAB04, "04"), (TAB01_BLOCK1, "01")):
            trips, s = pt.parse_tab_trips(tab, "2569-12", name)
            self.assertTrue(all(t["counts_as_purchase"] for t in trips), name)
            self.assertEqual(s["excluded_l"], 0)

    def test_over_allocation_flagged(self):
        rows = [["วันที่ 05/12/2569"], [], H, ["", "", "จ๊อบเปอร์", "ต้องบุญ"],
                ["ต้องบุญ", "70", "จำนวนลิตร", "  10,000 "], ["", "x", "ราคา/ลิตร", "38"], ["IR ระยอง", "x", "จำนวนเงิน"],
                ["", "", "มุกดาหาร"], ["", "", "ยางตลาด", "  12,000 "], ["", "", "กระนวน"], ["", "", "วานรนิวาส"]]
        trips, _ = pt.parse_tab_trips(rows, "2569-12", "05")
        self.assertTrue(trips and all(t["over_allocated"] for t in trips))

    def test_template_tab_returns_nothing(self):
        trips, s = pt.parse_tab_trips([["วันที่ /12/2569"], [], H] + EMPTY_BLOCK, "2569-12", "ฟอร์ม")
        self.assertEqual((trips, s["date"], s["trips"]), ([], "", 0))

    def test_no_driver_or_plate_in_output(self):
        trips, _ = pt.parse_tab_trips(TAB04, "2569-12", "04")
        self.assertFalse({"driver", "plate"} & set(trips[0]))
        self.assertEqual(set(trips[0]), set(pt.TRIP_FIELDS))


def mk(cells, n=16):
    row = [""] * n
    for i, v in cells.items():
        row[i] = v
    return row


# แท็บ "02" ของ PO 2569-06 (ข้อมูลจริง ตัดชื่อคนขับ/ทะเบียนออก) : หัวตาราง 3 ชนิด B7/91/95 ; หมายเหตุอยู่คอลัมน์ K
H3 = ["สถานที่รับน้ำมัน", "รถ/พขร", "รายการ", "B7", "91", "95", "รับจ้างขนส่ง", "ยอดสุทธิ", "ราคาขายตั๋ว", "ผู้ขาย", "หมายเหตุ"]
H3_CODES = H3 + ["", "⛽ : D/G91/G95"]
J = {2: "จ๊อบเปอร์", 3: "ต้องบุญ", 4: "ต้องบุญ", 5: "ต้องบุญ"}
JUNE02 = [
    ["วันที่ 02/06/2569"], [], H3, mk(J),
    mk({0: "ต้องบุญ", 1: "68", 2: "จำนวนลิตร", 3: "  12,000 ", 5: "  32,000 ", 6: "  -   ", 7: "  44,000 ", 12: "1/6/69 : ปรับลง บางคลัง 16.15 น."}),
    mk({1: "x", 2: "ราคา/ลิตร", 3: "34.88", 5: "39.76", 12: "⭐สตาร์ ฟูเอลส์  (SFL)"}),
    mk({0: "ดาว สระบุรี", 1: "x", 2: "จำนวนเงิน", 3: "  418,560 ", 5: "  1,272,320 ", 7: "  1,690,880.00 ", 10: " ราคาวันที่ 1 โหลดน้ำมันหลังเที่ยงคืน"}),
    mk({2: "มุกดาหาร", 12: "🔔สระบุรี :"}),
    mk({2: "ยางตลาด", 10: "ค่าขนส่ง 0.58", 12: "D/ULG/G91/G95/E20/B20"}),
    mk({2: "กระนวน", 3: "  12,000 ", 5: "  32,000 ", 11: "00:11", 12: "34.94/50.57/39.60/39.82/34.76/30.11"}),
    mk({2: "วานรนิวาส"}), [],
    H3, mk(J),
    mk({0: "ต้องบุญ", 1: "64", 2: "จำนวนลิตร", 3: "  25,000 ", 5: "  18,000 ", 6: "  -   ", 7: "  43,000 "}),
    mk({2: "ราคา/ลิตร", 3: "35.09", 5: "39.18"}),
    mk({0: "ไออาร์พีซี ระยอง", 2: "จำนวนเงิน"}),
    mk({2: "มุกดาหาร", 3: "  25,000 ", 5: "  18,000 "}),
    mk({2: "ยางตลาด", 10: "ค่าขนส่ง 0.9", 11: "18:00"}),
    mk({2: "กระนวน", 12: "2/6/69 : ปรับลงดีเซล 17.15 น."}), mk({2: "วานรนิวาส"}), [],
    H3_CODES, mk(J),
    mk({0: "ต้องบุญ", 1: "70", 2: "จำนวนลิตร", 3: "  22,000 ", 4: "  4,000 ", 5: "  18,000 ", 6: "  -   ", 7: "  44,000 ", 12: "อยุธยา : 35.31/39.32/39.52"}),
    mk({2: "ราคา/ลิตร", 3: "35.27", 4: "  39.28 ", 5: "39.48"}),
    mk({0: "ไออาร์พีซี นครหลวง", 2: "จำนวนเงิน"}),
    mk({2: "มุกดาหาร"}), mk({2: "ยางตลาด", 10: "ค่าขนส่ง 0.7", 11: "20:00"}), mk({2: "กระนวน"}),
    mk({2: "วานรนิวาส", 3: "  22,000 ", 4: "  4,000 ", 5: "  18,000 "}), [],
    H3, mk({2: "จ๊อบเปอร์", 3: "ตั๋วปั้มยางตลาด", 4: "ตั๋วปั้มยางตลาด", 5: "ตั๋วปั้มยางตลาด"}),
    mk({0: "ตั๋วปั้มยางตลาด", 1: "66", 2: "จำนวนลิตร", 3: "  15,000 ", 5: "  4,000 ", 6: "  -   ", 7: "  19,000 "}),
    mk({2: "ราคา/ลิตร", 3: "40.16", 5: "42.36"}),
    mk({0: "TPN บ้านไผ่", 2: "จำนวนเงิน"}),
    mk({2: "มุกดาหาร"}), mk({2: "ยางตลาด", 3: "  15,000 ", 5: "  4,000 ", 10: "ค่าขนส่ง 0.24"}), mk({2: "กระนวน"}), mk({2: "วานรนิวาส"}),
]


class TestThreeFuelLayout(unittest.TestCase):
    """แท็บ ม.ย./ก.ค. 2569 มีหัวตาราง B7/91/95 (ไม่มี B20/E20) : ต้องแมปคอลัมน์ตามหัวตาราง ไม่ใช่ตามตำแหน่งตายตัว"""

    def setUp(self):
        self.trips, self.summary = pt.parse_tab_trips(JUNE02, "2569-06", "02")

    def test_fuels_mapped_by_header_not_position(self):
        self.assertEqual({t["fuel"] for t in self.trips}, {"B7", "G91", "G95"})      # ไม่มี B20/E20 ปลอม
        self.assertEqual(self.summary["trips"], 4)
        self.assertEqual(self.summary["liters"], 44000 + 43000 + 44000 + 19000)
        self.assertEqual(self.summary["unallocated_l"], 0)

    def test_truck_68_to_krananuan_with_block_level_freight_fallback(self):
        t = {x["fuel"]: x for x in by(self.trips, truck="68")}
        self.assertEqual((t["B7"]["dest"], t["B7"]["dest_l"], t["B7"]["price"], t["B7"]["transport"]), ("กระนวน", 12000.0, 34.88, 0.58))
        self.assertEqual((t["G95"]["dest"], t["G95"]["dest_l"], t["G95"]["price"], t["G95"]["transport"]), ("กระนวน", 32000.0, 39.76, 0.58))
        self.assertEqual((t["B7"]["list_price"], t["G95"]["list_price"]), (34.94, 39.82))
        self.assertIn("สตาร์", t["B7"]["provider"])
        self.assertIn("โหลดน้ำมันหลังเที่ยงคืน", t["B7"]["price_note"])

    def test_truck_64_and_70_destinations_and_freight(self):
        t64 = by(self.trips, truck="64")
        self.assertEqual({(x["fuel"], x["dest"], x["dest_l"], x["transport"]) for x in t64},
                         {("B7", "มุกดาหาร", 25000.0, 0.9), ("G95", "มุกดาหาร", 18000.0, 0.9)})
        t70 = {x["fuel"]: x for x in by(self.trips, truck="70")}
        self.assertEqual((t70["G91"]["dest"], t70["G91"]["dest_l"], t70["G91"]["price"]), ("วานรนิวาส", 4000.0, 39.28))
        self.assertEqual((t70["B7"]["list_price"], t70["G91"]["list_price"], t70["G95"]["list_price"]), (35.31, 39.32, 39.52))

    def test_ticket_pump_spelled_with_mai_tho_is_detected(self):
        t66 = {x["fuel"]: x for x in by(self.trips, truck="66")}
        self.assertTrue(all(x["source_kind"] == "ตั๋วปั๊ม" for x in t66.values()))
        self.assertEqual((t66["B7"]["dest"], t66["B7"]["dest_l"], t66["B7"]["price"], t66["B7"]["transport"]), ("ยางตลาด", 15000.0, 40.16, 0.24))
        self.assertEqual((t66["G95"]["dest_l"], t66["G95"]["price"]), (4000.0, 42.36))

    def test_liters_conserved(self):
        for row, fuel in {(t["row"], t["fuel"]) for t in self.trips}:
            rows = by(self.trips, row=row, fuel=fuel)
            self.assertAlmostEqual(sum(t["dest_l"] for t in rows), rows[0]["purchased_l"])


if __name__ == "__main__":
    unittest.main()
