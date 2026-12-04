import csv
import os
import tempfile
import unittest
from datetime import date

import openpyxl

import pos_daily as pd_


def make_xlsx(path, start, end, docs):
    """docs = [(channel_header, docno, 'dd/mm/yyyy hh:mm', [(product, price, qty), ...])] เลียนโครงสร้างรายงาน POS"""
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["สรุปยอดขาย-รับชำระเงิน (แสดงรายการสินค้า)"])
    ws.append(["สาขา : A1 : V1 สาย มิเตอร์ 65, B5 : หน้าปั๊มสามทอง"])
    ws.append([f"วันที่ : {start} ถึง {end}"])
    ws.append([])
    ws.append(["ที่", "เลขที่เอกสาร", "วันที่เอกสาร", "รหัสลูกค้า", "ลูกค้า"])
    last, n = None, 0
    for ch, docno, dt, items in docs:
        if ch != last:
            ws.append([ch])
            last = ch
        n += 1
        ws.append([n, docno, dt, "C1", "ลูกค้า", "1,000.00"])
        ws.append(["รายการสินค้า", "ราคาต่อหน่วย", "จำนวน"])
        for p, price, q in items:
            ws.append([p, price, q])
    wb.save(path)


class TestPosDaily(unittest.TestCase):
    ZONES = {"A1": "back+meter", "B5": "front"}

    def test_fuel_mapping(self):
        f = pd_.fuel_of
        self.assertEqual([f("DS-S ดีเซล (S)"), f("DSCX ดีเซลบี7 คาลเท๊กซ์"), f("PDSCX พาวเวอร์ดีเซล"), f("DS ดีเซล"), f("DKC DIESEL B7")], ["DIESEL"] * 5)
        self.assertEqual([f("G95-CX แก๊สฯ-95"), f("G95KN แก๊ส95"), f("G91 แก๊สฯ 91"), f("B20-CX ดีเซล บี20")], ["G95", "G95", "G91", "B20"])
        self.assertIsNone(f("DISCOUNT_BILL ส่วนลดท้ายบิล"))
        self.assertIsNone(f("03010001 น้ำยาเอ็กซ์ตร้าบลู"))

    def test_daily_totals_dedup_and_exclusions(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = os.path.join(d, "a.xlsx"), os.path.join(d, "b.xlsx")
            doc1 = ("A1 : V1 สาย มิเตอร์ 65", "SRA1", "01/12/2026 09:00", [("DS-S ดีเซล (S)", 39.9, 150), ("G95-S แก๊สฯ 95 (S)", 38.0, 280),
                                                                           ("DISCOUNT_BILL ส่วนลดท้ายบิล", 1, 1)])
            doc2 = ("A1 : V1 สาย มิเตอร์ 65", "SRA2", "02/12/2026 10:00", [("DS ดีเซล", 39.9, 100)])
            doc3 = ("B5 : หน้าปั๊มสามทอง", "SIB3", "02/12/2026 11:00", [("DSCX ดีเซลบี7 คาลเท๊กซ์", 40, 50), ("B20-CX ดีเซล บี20", 35, 20)])
            make_xlsx(a, "01/12/2026", "02/12/2026", [doc1, doc2])
            make_xlsx(b, "02/12/2026", "03/12/2026", [doc2, doc3])      # doc2 ซ้ำข้ามไฟล์ -> นับครั้งเดียว
            rows, rep = pd_.build_daily([b, a], self.ZONES)
            got = {(r["date"], r["channel"], r["fuel"]): r["liters"] for r in rows}
            self.assertEqual(got, {("2026-12-01", "A1", "DIESEL"): 150.0, ("2026-12-01", "A1", "G95"): 280.0,
                                   ("2026-12-02", "A1", "DIESEL"): 100.0, ("2026-12-02", "B5", "DIESEL"): 50.0,
                                   ("2026-12-02", "B5", "B20"): 20.0})
            self.assertEqual(rep["dup_docs_skipped"], 1)
            self.assertEqual((rep["first"], rep["last"], rep["missing_days"], rep["unknown_channels"]), ("2026-12-01", "2026-12-02", [], []))
            self.assertEqual({r["zone"] for r in rows if r["channel"] == "B5"}, {"front"})

    def test_missing_day_and_unknown_channel_reported(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "a.xlsx")
            make_xlsx(p, "01/12/2026", "03/12/2026", [("A1 : V1 x", "S1", "01/12/2026 09:00", [("DS ดีเซล", 1, 10)]),
                                                      ("A9 : V9 x", "S2", "03/12/2026 09:00", [("DS ดีเซล", 1, 10)])])
            rows, rep = pd_.build_daily([p], self.ZONES)
            self.assertEqual(rep["missing_days"], ["2026-12-02"])
            self.assertEqual(rep["unknown_channels"], ["A9"])

    def test_load_zones(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.csv")
            with open(p, "w", encoding="utf-8", newline="") as f:
                csv.writer(f).writerows([["pos_code", "name", "type", "zone", "note"], ["B5", "หน้าปั๊ม", "pump", "front", ""]])
            self.assertEqual(pd_.load_zones(p), {"B5": "front"})


if __name__ == "__main__":
    unittest.main()
