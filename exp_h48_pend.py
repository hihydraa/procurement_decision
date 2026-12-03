"""
การทดลอง: ตัวแปร "ราคาที่ผู้ค้าประกาศล่วงหน้า" ในโมเดลแนวโน้ม 48 ชม. (ดีเซล + G95)

ที่มา (3/12/2026) : exp_b7_pend.py — ดีเซล 24 ชม. + pend ผ่านเกณฑ์ (AUC 0.802 → 0.825) ; เจ้าของระบบถามว่าจะช่วยราคา 48 ชม. ไหม
   เพราะโมเดล 48 ชม. ยังอ่อน (ชุดที่ใช้จริง v1 : ย้อนหลัง AUC ดีเซล 0.683 ถูก 59% ผิดทิศ 23% ; G95 0.664 / 61% / 25%)
   เวลาที่ราคาประกาศล่วงหน้าเข้าระบบ (มิ.ย. 2025–พ.ย. 2026 ; สัดส่วนวันที่มีแล้ว) : ดีเซล 12:00 35% · 15:30 37% · 18:00 53% · 20:30 55% ;
   G95 28% · 28% · 48% · 49% — ส่วนใหญ่โพสต์ 15:30–18:00 จึงใช้ได้กับรอบ 20:30 โดยไม่ต้องรอเพิ่ม

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  key : B7_H48 , G95_H48 ณ 20:30 (walk-forward เดียวกับโมเดลที่ใช้ ; exp_headsup_rate.wf)
  เดิม = ชุดที่ใช้จริง v1 (8 ตัว)
  ตัวเลือก : P = v1 + pend 5 ตัว ; PS = v1s + pend (แบบที่ผ่านใน 24 ชม. ของดีเซล) ; V2 = ชุด v2 ทั้งหมด
  ผ่าน (ทุกข้อ ; ต่อ key) : 1) AUC เฉลี่ย +0.01 และไม่แย่ลงทั้งสองครึ่ง ; 2) ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด ;
     3) คืนที่มีราคาประกาศขึ้นล่วงหน้า "ทายลงแต่ขึ้นจริง" ลดลง (หรือ 0 ทั้งคู่)
  ผ่านหลายตัว → AUC สูงสุด (ห่าง < 0.005 เลือกตัวที่เปลี่ยนน้อยกว่า : P < PS < V2)
  รายงานเพิ่ม : เทียบกับเงา 48 ชม. + น้ำมันดิบ (crude.py) ไม่ใช่เกณฑ์

ผล (รัน 2026-12-03 หลังแก้ pend — PR #111) : ไม่ผ่านทั้งสองชนิด → คงเดิม
   ดีเซล : เดิม v1 AUC 0.685 (0.702/0.672) ถูก 59% ผิดทิศ 23% ; คืนประกาศขึ้น (430) ทายลงแต่ขึ้นจริง 4.1%
           PS AUC 0.711 (0.710/0.713) ✓ ถูก 63% ผิดทิศ 20% ✓ แต่คืนประกาศขึ้น 4.1% → 6.2% ✗ ; P 0.690 ✗ ; V2 0.682 ✗
   G95   : เดิม 0.666 (0.643/0.683) ถูก 61% ผิดทิศ 25% ; PS 0.680 (ครึ่งแรก 0.639 ✗) ผิดทิศ 22% ; V2 0.682 (ครึ่งหลัง 0.674 ✗) ; P 0.664 ✗
   → ราคาประกาศล่วงหน้าบอกได้ถึงคืนนี้–พรุ่งนี้ (24 ชม.) แต่ราคา 2 วันข้างหน้าขึ้นกับ MOPS/ประกาศของวันพรุ่งนี้ซึ่งยังไม่รู้ ;
     ชุด v1s (ลดน้ำหนัก MOPS ค้าง) ช่วยดีเซล 48 ชม. (AUC +0.026) แต่ทำให้คืนที่ประกาศขึ้นทายลงผิดมากขึ้น

ใช้: python exp_h48_pend.py <data_dir สัญญาณที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np

import exp_b7_pend as XP
import exp_headsup_rate as X
import fit_model as F
import model as M
import signals as S

warnings.filterwarnings("ignore")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    a = ap.parse_args()
    prices, tables = F.load(a.data_dir)
    book = S.PriceBook(prices)
    out = {}
    for fuel in ("B7", "G95"):
        df = F.build_outlook_dataset(book, tables, fuel, 48, M.OUTLOOK_REF_HOUR, v2=True)
        y = df.y.to_numpy()
        recs = df.to_dict("records")
        X1 = np.vstack([M.vectorize(r) for r in recs])
        Xs = np.vstack([M.vectorize_stale(r) for r in recs])
        Xp = XP.pend_matrix(df)
        X2 = np.vstack([M.vectorize_v2(r) for r in recs])
        target = Xp[:, XP.PEND.index("pend_up_n")] > 0
        allm = np.ones(len(y), bool)
        c0, pr0, pf0 = X.wf(X1, y, True)
        a0, s0, t0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm), X.stats(y, c0, target)
        print(f"\n== {fuel}_H48 : {len(y)} วัน ; คืนที่มีราคาประกาศขึ้นล่วงหน้า {int(target.sum())}")
        print(f"   เดิม (v1) : AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f}) ; {X.fmt(s0)} ; คืนประกาศขึ้น {X.fmt(t0)}")
        res = {}
        for var, Xm in (("P", np.column_stack([X1, Xp])), ("PS", np.column_stack([Xs, Xp])), ("V2", X2)):
            c1, pr1, pf1 = X.wf(Xm, y, True)
            a1, s1, t1 = X.auc3(y, pr1, pf1), X.stats(y, c1, allm), X.stats(y, c1, target)
            ok1 = a1[0] - a0[0] >= 0.01 and a1[1] >= a0[1] and a1[2] >= a0[2]
            ok2 = (not s1["n"] or not s0["n"]) or (s1["right"] >= s0["right"] and s1["wrong"] <= s0["wrong"] + 0.01)
            ok3 = t1["down_but_up"] < t0["down_but_up"] or (t0["down_but_up"] == 0 and t1["down_but_up"] == 0)
            res[var] = (ok1 and ok2 and ok3, a1[0])
            print(f"   {var:<2}: AUC {a1[0]:.3f} (ครึ่ง {a1[1]:.3f}/{a1[2]:.3f}) [{'✓' if ok1 else '✗'}] ; {X.fmt(s1)} [{'✓' if ok2 else '✗'}] ;"
                  f" คืนประกาศขึ้น ทายลงแต่ขึ้นจริง {t1['down_but_up']:.1%} [{'✓' if ok3 else '✗'}] → {'ผ่าน' if res[var][0] else 'ไม่ผ่าน'}")
        passed = {k: v for k, (ok, v) in res.items() if ok}
        if not passed:
            out[fuel] = "ไม่ผ่าน → คงเดิม"
        else:
            best = max(passed, key=passed.get)
            for k in ("P", "PS", "V2"):
                if k in passed and passed[best] - passed[k] < 0.005:
                    best = k
                    break
            out[fuel] = f"ใช้ {best}"
    print("\n== สรุป : " + " ; ".join(f"{k}_H48 {v}" for k, v in out.items()))


if __name__ == "__main__":
    main()
