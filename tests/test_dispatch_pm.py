"""แผนส่งรถช่วงบ่ายในไลน์ (เจ้าของระบบ 24/11/2026) : หน้างานตัดสินใจ 10:00–20:00 → การ์ด/ข้อความ/แจ้งเตือนจาก engine.decide_dispatch
ผลจริงแยกตามช่วงที่ออกคำแนะนำ (บ่าย/ค่ำ) แทนการรวมก้อนเดียว"""
import os
import sys
import unittest

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import line_flex as F  # noqa: E402
import line_outlook as L  # noqa: E402
import test_line_outlook as T  # noqa: E402


def _dlog():
    """DispatchLog : D15 ดีเซล 3 วัน (เร่ง 2 ครั้งขึ้นจริงทั้งคู่ , ชะลอ 1 ครั้งลงจริง) ; D20 1 วัน ; แถวซ้ำวัน/ช่วงเดียวกันนับรอบแรก"""
    rows = [["2026-11-20 15:47", "2026-11-20", "D15", "B7", 10, "URGENT", 0.60],
            ["2026-11-20 17:05", "2026-11-20", "D15", "B7", 10, "WAIT", -1.00],      # รอบที่สองของวันเดียวกัน ไม่นับ
            ["2026-11-21 15:47", "2026-11-21", "D15", "B7", 10, "URGENT", 0.40],
            ["2026-11-22 15:47", "2026-11-22", "D15", "B7", 10, "WAIT", -0.50],
            ["2026-11-22 20:47", "2026-11-22", "D20", "B7", 10, "URGENT", -0.30],
            ["2026-11-22 15:47", "2026-11-22", "D15", "B7", 8, "URGENT", 0.90]]      # ระยะเดินทางอื่น ไม่นับ
    return pd.DataFrame(rows, columns=["asof", "date", "window", "fuel", "lead", "action_code", "outcome_delta"])


def _decisions(b7="URGENT", g95="NORMAL", asof="2026-11-24 15:47", win="D15"):
    a = pd.Timestamp(asof)
    mk = lambda fuel, code, grade: {"fuel": fuel, "window": win, "lead": 10, "asof": a, "arrive": a + pd.Timedelta(hours=10),
                                    "action_code": code, "raw_action_code": code if grade != "อ่อน" else "WAIT", "quality": {"grade": grade},
                                    "p_rise": 0.62, "p_fall": 0.08, "base_rise": 0.35, "base_fall": 0.30}
    return {"diesel": mk("B7", b7, "ดี"), "gasohol95": mk("G95", g95, "อ่อน"), "x": {"fuel": "B7", "action_code": "NO_DATA"}}


def _inp_pm(**kw):
    inp = T._inp(asof="2026-11-24 15:47", ref="2026-11-24 15:30")
    inp["dispatch"] = L.dispatch_input(_decisions(**kw), _dlog(), 10)
    return inp


class DispatchInputTest(unittest.TestCase):
    def test_live_stats_by_window(self):
        dp = L.dispatch_input(_decisions(), _dlog(), 10)
        self.assertEqual(set(dp), {"B7", "G95"})                                     # NO_DATA ไม่ใส่
        lv = dp["B7"]["live"]
        self.assertEqual(lv["n"], 3)                                                 # D15 เท่านั้น , ระยะ 10 ชม. , รอบแรกของวัน
        self.assertAlmostEqual(lv["gain"], (0.60 + 0.40 + 0.50) / 3)
        self.assertEqual(lv["urgent"], {"n": 2, "rate": 1.0})
        self.assertEqual(lv["wait"], {"n": 1, "rate": 1.0})
        self.assertIsNone(dp["G95"]["live"])
        self.assertEqual((dp["B7"]["arrive"], dp["G95"]["grade"]), ("2026-11-25 01:47", "อ่อน"))

    def test_view(self):
        dp = L.dispatch_input(_decisions(), _dlog(), 10)
        v = L.dispatch_view(dp["B7"])
        self.assertEqual((v["verdict"], v["tone"]), ("⚡ เร่งส่งรถ", "up"))
        self.assertEqual(v["why"], "ถ้ารอ 1 วัน โอกาสราคา ณ เวลาถึงคลังแพงขึ้น 62% (ปกติ 35%)")
        self.assertEqual(v["arrive"], "ออก 15:47 ถึงคลังราว 01:47 (25/11) (เดินทาง 10 ชม.)")
        self.assertEqual(v["live"], "ผลจริงช่วง 15:30–20:30: 3 วัน · ได้เปรียบเฉลี่ย +0.50 บาท/ลิตร/วัน · เร่งส่ง 2 ครั้ง ราคาขึ้นจริง 100%")
        g = L.dispatch_view(dp["G95"])
        self.assertEqual((g["verdict"], g["tone"]), ("➖ ส่งตามแผน", "flat"))
        self.assertIn("ยังไม่แม่นพอ", g["why"])
        self.assertEqual(g["live"], "ผลจริงช่วงนี้: ยังไม่มี")


class DispatchAlertTest(unittest.TestCase):
    def test_sends_urgent_or_wait_in_window(self):
        text, ref = L.dispatch_alert(_inp_pm(), pd.Timestamp("2026-11-24 15:50"))
        self.assertEqual(ref, "dispatch-20261124-D15")
        self.assertTrue(text.startswith("🚚 ส่งรถตอนนี้ดีไหม (ข้อมูล 15:47 น. · ทดลอง)"))
        self.assertIn("ดีเซล: ⚡ เร่งส่งรถ — ถ้ารอ 1 วัน", text)
        self.assertNotIn("แก๊สโซฮอล์ 95", text)                                       # ส่งตามแผน = ไม่แจ้ง
        text, _ = L.dispatch_alert(_inp_pm(b7="WAIT"), pd.Timestamp("2026-11-24 15:50"))
        self.assertIn("ดีเซล: ⏸ ชะลอได้ — ถ้ารอ 1 วัน โอกาสถูกลง 8%", text)

    def test_silent_cases(self):
        now = pd.Timestamp("2026-11-24 15:50")
        self.assertEqual(L.dispatch_alert(_inp_pm(b7="NORMAL"), now), (None, None))
        self.assertEqual(L.dispatch_alert(_inp_pm(b7="GRADUAL"), now), (None, None))
        self.assertEqual(L.dispatch_alert(_inp_pm(asof="2026-11-24 13:10", win="D12"), now), (None, None))   # ช่วงเที่ยงไม่แจ้ง
        self.assertEqual(L.dispatch_alert(_inp_pm(), pd.Timestamp("2026-11-24 19:05")), (None, None))      # รถออกไปแล้ว
        self.assertEqual(L.dispatch_alert(_inp_pm(), pd.Timestamp("2026-11-25 00:10")), (None, None))
        self.assertEqual(L.dispatch_alert(T._inp(), now), (None, None))                                  # ไม่มีข้อมูลแผนส่งรถ


class DispatchDisplayTest(unittest.TestCase):
    def test_text_afternoon_only(self):
        text = L.build_message(_inp_pm(), T._log(), on_demand=True)[0]
        self.assertIn("🚚 ส่งรถตอนนี้ดีไหม [ทดลอง] · ประเมิน 15:47 น.", text)
        self.assertIn("รอบ 15:30 (1/40 วัน): ฟันธง 1 · ถูก 0 · ผิดทิศ 1 · ราคานิ่ง 0", text)
        evening = T._inp(asof="2026-11-24 21:35", ref="2026-11-24 20:30")
        evening["dispatch"] = L.dispatch_input(_decisions(asof="2026-11-24 21:35", win="D20"), _dlog(), 10)
        self.assertNotIn("🚚", L.build_message(evening, T._log(), on_demand=True)[0])

    def test_flex_first_bubble(self):
        car = F.build_flex(_inp_pm(), T._log(), None)["contents"]["contents"]
        self.assertEqual(car[0]["header"]["contents"][0]["text"], "🚚 ส่งรถตอนนี้ดีไหม")
        self.assertEqual(car[0]["header"]["contents"][1]["text"], "ประเมิน 15:47 น. 24/11 · ระยะเดินทาง 10 ชม.")
        perf = [n["text"] for n in __import__("test_line_flex").walk(car[-1], []) if n.get("type") == "text"]
        self.assertIn("รอบ 15:30 (1/40 วัน): ฟันธง 1 · ถูก 0 · ผิดทิศ 1 · ราคานิ่ง 0", perf)
        evening = F.build_flex(T._inp(), T._log(), None)["contents"]["contents"]
        self.assertEqual(evening[0]["header"]["contents"][0]["text"], "🧭 ควรโหลดเมื่อไร")

    def test_dashboard_split_by_window(self):
        import main
        h = main.build_dispatch_live(_dlog(), 10)
        self.assertIn("ดีเซล · บ่าย 15:30–20:30</td><td>3 วัน", h)
        self.assertIn("ดีเซล · ค่ำ 20:30 ขึ้นไป</td><td>1 วัน", h)


if __name__ == "__main__":
    unittest.main()


class DieselAlertTest(unittest.TestCase):
    """แจ้งเตือนดีเซลเที่ยง/ค่ำ (เจ้าของระบบ 1/12/2026 : เริ่มส่งรถจริง)"""

    def _noon(self, code="NORMAL"):
        inp = T._inp(asof="2026-12-01 13:40", ref="2026-11-30 20:30")
        inp["dispatch"] = L.dispatch_input(_decisions(b7=code, asof="2026-12-01 13:40", win="D12"), _dlog(), 10)
        return inp

    def _night(self, win="D20", asof="2026-12-01 20:47"):
        inp = T._inp(b7="UP_STRONG", asof=asof, ref="2026-12-01 20:30")
        inp["dispatch"] = L.dispatch_input(_decisions(b7="URGENT", asof=asof, win=win), _dlog(), 10)
        return inp

    def test_noon_every_verdict_once_a_day_before_1530(self):
        text, ref = L.noon_alert(self._noon(), pd.Timestamp("2026-12-01 13:45"))
        self.assertEqual(ref, "noon-20261201-D12-B7")
        self.assertIn("ดีเซล แผนส่งรถ 12:00–15:30 (ข้อมูล 13:40 น.)", text)
        self.assertIn("➖ ส่งตามแผน", text)
        self.assertIn("ถึงคลังราว 23:40", text)
        self.assertTrue(text.endswith("พิมพ์ forecast ในกลุ่มเพื่อดูรายละเอียด"))
        self.assertIn("⚡ เร่งส่งรถ", L.noon_alert(self._noon("URGENT"), pd.Timestamp("2026-12-01 13:45"))[0])
        self.assertEqual(L.noon_alert(self._noon(), pd.Timestamp("2026-12-01 15:31")), (None, None))   # เลยช่วงแล้ว
        self.assertEqual(L.noon_alert(_inp_pm(), pd.Timestamp("2026-11-24 15:50")), (None, None))      # ช่วง 15:30 ใช้ dispatch_alert เดิม

    def test_night_outlook_and_d20_in_one_message(self):
        text, ref = L.night_alert(self._night(), pd.Timestamp("2026-12-01 20:50"))
        self.assertEqual(ref, "night-20261201-B7")
        self.assertIn("แนวโน้ม 24 ชม.: 📈📈 ขึ้นแรง", text)
        self.assertIn("แผนส่งรถหลัง 20:30: ⚡ เร่งส่งรถ", text)
        text, _ = L.night_alert(self._night(win="D15"), pd.Timestamp("2026-12-01 20:50"))
        self.assertIn("แผนส่งรถหลัง 20:30: ยังไม่มีผลรอบนี้", text)

    def test_night_not_before_2030_data_or_next_day(self):
        early = self._night(asof="2026-12-01 18:10")                                                  # รอบล่วงหน้าเพราะกองทุน
        self.assertEqual(L.night_alert(early, pd.Timestamp("2026-12-01 18:15")), (None, None))
        self.assertEqual(L.night_alert(self._night(), pd.Timestamp("2026-12-02 00:10")), (None, None))
        stale = T._inp(asof="2026-12-01 20:47", ref="2026-11-30 20:30")
        self.assertEqual(L.night_alert(stale, pd.Timestamp("2026-12-01 20:50")), (None, None))


class NextDayOrderTest(unittest.TestCase):
    """อ่านวันถัดไป (1/12/2026) : แผนส่งรถของวันนี้ต้องไม่ถูกซ่อนด้วยคำแนะนำของคืนก่อน และ '🛒 โหลดคืนก่อน' ต้องบอกว่าเลยเวลา"""

    def _inp(self, asof="2026-12-01 12:18"):
        inp = T._inp(b7="DOWN_STRONG", g95="UNCLEAR", asof=asof, ref="2026-11-30 20:30")
        inp["dispatch"] = L.dispatch_input(_decisions(b7="NORMAL", asof=asof, win="D12"), _dlog(), 10)
        return inp

    def test_expire_advice(self):
        self.assertEqual(L.expire_advice("🛒 โหลดคืน 30/11\n   • เหตุผล"), "⌛ เลยเวลาแล้ว (เดิม: โหลดคืน 30/11)\n   • เหตุผล")
        self.assertEqual(L.expire_advice("⏳ รอโหลดบ่ายวันที่ 01/12 (หลัง 16:00 น.)"), "⏳ รอโหลดบ่ายวันที่ 01/12 (หลัง 16:00 น.)")

    def test_flex_puts_today_dispatch_first(self):
        out = F.build_flex(self._inp(), T._log())
        kinds = [json_text(b) for b in out["contents"]["contents"]]
        self.assertIn("ส่งรถ", kinds[0])
        if any("ควรโหลดเมื่อไร" in k for k in kinds):
            self.assertIn("ควรโหลดเมื่อไร", kinds[1])
            self.assertNotIn("🛒", kinds[1])

    def test_text_puts_today_dispatch_first(self):
        text, _ = L.build_message(self._inp(), T._log(), on_demand=True)
        i = text.find("🚚 ส่งรถตอนนี้ดีไหม")
        self.assertGreater(i, 0)
        j = text.find("🧭")
        self.assertTrue(j == -1 or i < j)

    def test_same_night_keeps_advice_first(self):
        inp = self._inp(asof="2026-11-30 20:47")
        self.assertFalse(L.advice_stale(inp, [("B7", "ดีเซล")]))
        self.assertTrue(L.advice_stale(self._inp(), [("B7", "ดีเซล")]))


def json_text(b):
    import json
    return json.dumps(b, ensure_ascii=False)
