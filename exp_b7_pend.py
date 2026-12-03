"""
การทดลอง: ให้โมเดลแนวโน้มดีเซล 24 ชม. (B7_H24) ใช้ตัวแปร "ราคาที่ผู้ค้าประกาศล่วงหน้า" แบบเดียวกับโมเดล G95 (ชุด v2)

ที่มา (3/12/2026) : คืน 3/12 รอบ 20:30 ดีเซลทาย "ลงแรง" (โอกาสลง 81% ; MOPS ดีเซลปิด −2.65) ขณะที่ SFL ประกาศขึ้นตอน 17:29 มีผล 02:00
   (ดีเซล +0.03 ถึง +0.53) — เจ้าถูกสุด (ไออาร์ ระยอง) ยังไม่ประกาศ ราคาต่ำสุดตลาดหลังปรับตามประกาศ ≈ +0.00
   โมเดลดีเซลชุด v1s นับเพียง "จำนวนเจ้าที่ประกาศ" ไม่มีตัวแปร pend (ราคาต่ำสุดตลาดหลังการปรับที่โพสต์แล้วแต่ยังไม่มีผล) ซึ่ง G95 (v2) มี ;
   ไม่เคยมีบันทึกการทดสอบ B7_H24 ชุด v2 ; เจ้าของระบบสั่งให้ทดลอง (3/12/2026)

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูล : oil-bot/training_data + แท็บ Entry_* ถึง 3/12/2026 ; เป้าหมาย/walk-forward เดียวกับโมเดลที่ใช้ (exp_headsup_rate.wf)
  ตัวเลือก : P  = ชุดที่ใช้ (v1s) + ตัวแปรประกาศล่วงหน้า 5 ตัว (pend , pend_pos , pend_neg , pend_up_n , pend_dn_n ; ตัดเหมือน v2)
             V2 = ชุด v2 ทั้งหมด (25 ตัว แบบ G95)
  คืนเป้าหมาย : คืนที่มีราคาประกาศขึ้นล่วงหน้าแล้ว ณ 20:30 (pend_up_n > 0)
  ผ่าน (ทุกข้อ) : 1) AUC เฉลี่ย (ขึ้น/ลง) +0.01 และไม่แย่ลงทั้งสองครึ่ง ; 2) ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด ;
     3) คืนเป้าหมาย "ทายลงแต่ขึ้นจริง" ลดลง (หรือ 0 ทั้งคู่)
  ผ่านทั้งคู่ → AUC สูงกว่า (ห่าง < 0.005 เลือก P เพราะเปลี่ยนน้อยกว่า)
  ข้อควรระวัง : ตัวแปร pend ต้องมีตารางราคาพร้อมเวลาโพสต์ (ตั้งแต่เริ่มบันทึก) ; ผลเดี่ยวคืน 3/12 ยังไม่รู้ (ไม่อยู่ในชุดทดสอบ)

ผล (รันซ้ำ 2026-12-03 หลังแก้ pend ใน signals.price_features — PR #111 ; รอบแรกใช้ pend ที่เพี้ยนจากอายุราคา 1 วัน) :
   ผ่านทั้งคู่ → เลือก P (รออนุมัติจากเจ้าของระบบก่อนใช้จริง)
   เดิม v1s : AUC 0.802 (0.836/0.772) ; ฟันธง 372 ถูก 69% ผิดทิศ 11% ; คืนประกาศขึ้น (433 คืน) ทายลงแต่ขึ้นจริง 3.2%
   P        : AUC 0.820 (0.862/0.774) ✓ ; ฟันธง 353 ถูก 72% ผิดทิศ 9% ✓ ; คืนประกาศขึ้น 2.0% ✓
   V2       : AUC 0.825 (0.872/0.775) ✓ ; ฟันธง 383 ถูก 70% ผิดทิศ 12% ✓ ; คืนประกาศขึ้น 2.3% ✓  (ห่าง P 0.005 → เลือก P ที่เปลี่ยนน้อยกว่าและผิดทิศน้อยกว่า)
   (รอบแรกก่อนแก้ : P 0.825 / 73% / 8% — ข้อสรุปเหมือนเดิม)
   คืน 3/12 : ไม่มีราคารายคลังที่ประกาศล่วงหน้า (SFL ส่งเป็นข้อความเตือน + เรท) → pend = 0 , P ยังทาย "ลงแรง"

ใช้: python exp_b7_pend.py <data_dir สัญญาณที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_headsup_rate as X
import fit_model as F
import model as M
import signals as S

warnings.filterwarnings("ignore")
PEND = ("pend", "pend_pos", "pend_neg", "pend_up_n", "pend_dn_n")


def pend_matrix(df: pd.DataFrame) -> np.ndarray:
    def v(r, k):
        x = r.get(k)
        if x is None or (isinstance(x, float) and np.isnan(x)):
            return 0.0
        lo, hi = M.CLIPS_V2[k]
        return float(min(max(float(x), lo), hi))
    return np.array([[v(r, k) for k in PEND] for r in df.to_dict("records")])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    a = ap.parse_args()
    prices, tables = F.load(a.data_dir)
    book = S.PriceBook(prices)
    df = F.build_outlook_dataset(book, tables, "B7", 24, M.OUTLOOK_REF_HOUR, v2=True)
    y = df.y.to_numpy()
    recs = df.to_dict("records")
    X0 = np.vstack([M.vectorize_stale(r) for r in recs])
    Xp = pend_matrix(df)
    X2 = np.vstack([M.vectorize_v2(r) for r in recs])
    target = Xp[:, PEND.index("pend_up_n")] > 0
    allm = np.ones(len(y), bool)
    print(f"== B7_H24 : {len(y)} วัน ; คืนที่มีราคาประกาศขึ้นล่วงหน้า {int(target.sum())} คืน "
          f"(ในคืนเหล่านี้ราคาต่ำสุดตลาดขึ้นจริง {np.mean(y[target] >= M.OUTLOOK_SMALL):.0%} ลงจริง {np.mean(y[target] <= -M.OUTLOOK_SMALL):.0%})")
    c0, pr0, pf0 = X.wf(X0, y, True)
    a0, s0, t0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm), X.stats(y, c0, target)
    print(f"   เดิม (v1s) : AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f})")
    print(f"          ทั้งช่วง {X.fmt(s0)}")
    print(f"          คืนประกาศขึ้น {X.fmt(t0)}")
    res = {}
    for var, Xm in (("P", np.column_stack([X0, Xp])), ("V2", X2)):
        c1, pr1, pf1 = X.wf(Xm, y, True)
        a1, s1, t1 = X.auc3(y, pr1, pf1), X.stats(y, c1, allm), X.stats(y, c1, target)
        ok1 = a1[0] - a0[0] >= 0.01 and a1[1] >= a0[1] and a1[2] >= a0[2]
        ok2 = (not s1["n"] or not s0["n"]) or (s1["right"] >= s0["right"] and s1["wrong"] <= s0["wrong"] + 0.01)
        ok3 = t1["down_but_up"] < t0["down_but_up"] or (t0["down_but_up"] == 0 and t1["down_but_up"] == 0)
        res[var] = (ok1 and ok2 and ok3, a1[0])
        print(f"   {var:<2}: AUC {a1[0]:.3f} (ครึ่ง {a1[1]:.3f}/{a1[2]:.3f}) [{'✓' if ok1 else '✗'}]")
        print(f"          ทั้งช่วง {X.fmt(s1)} [{'✓' if ok2 else '✗'}]")
        print(f"          คืนประกาศขึ้น {X.fmt(t1)} [{'✓' if ok3 else '✗'}]  → {'ผ่าน' if res[var][0] else 'ไม่ผ่าน'}")
    passed = {k: v for k, (ok, v) in res.items() if ok}
    choice = "ไม่ผ่าน → คงเดิม" if not passed else ("ใช้ P" if "P" in passed and max(passed.values()) - passed["P"] < 0.005 else f"ใช้ {max(passed, key=passed.get)}")
    print(f"\n== สรุป : {choice}")


if __name__ == "__main__":
    main()
