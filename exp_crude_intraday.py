"""
การทดลอง: น้ำมันดิบที่ขยับหลัง MOPS ปิด (15:00 → 20:00 น. เวลาไทย) ในโมเดลแนวโน้มราคาหน้าคลัง

ที่มา (3/12/2026) : exp_crude.py / exp_crude2.py พบว่าน้ำมันดิบมีผลต่อราคา Jobber ราว 2 วันจริง แต่ส่งผ่าน MOPS ที่โมเดลมีแล้ว ;
   ช่องว่างเดียวที่ MOPS ยังไม่รู้คือการขยับหลัง MOPS ปิด (~15:30) ถึงเวลาตัดสินใจ 20:30 ; เจ้าของระบบอนุญาตให้ดึงราคารายชั่วโมง
   จาก Yahoo Finance (CL=F , BZ=F ; 15/07/2024–3/12/2026) และสั่งให้ทดลอง

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ตัวแปร ณ 20:30 วัน t : after = % เปลี่ยนของราคาปิดแท่ง 1 ชม. ที่เริ่ม 19:00 (ปิด 20:00) เทียบแท่งที่เริ่ม 14:00 (ปิด 15:00)
     ของวันเดียวกัน (เวลาไทย) ; ไม่มีการซื้อขาย (เสาร์–อาทิตย์/วันหยุด) = 0 ; ตัด ±10
  ตัวเลือก : W = เดิม + after ของ WTI ; B = เดิม + after ของ Brent
  key : ดีเซล/G95 × 24 ชม. , 48 ชม. และ 16 ชม. (20:30 → 12:30 วันถัดไป ; ช่วงข้ามคืน)
  ผ่าน (ต่อ key) = เกณฑ์เดียวกับ exp_crude.py : AUC เฉลี่ย +0.01 และไม่แย่ลงทั้งสองครึ่ง ; ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด
  ผ่านทั้งคู่ → AUC สูงกว่า (ห่าง < 0.005 เลือก W)
  ข้อควรระวัง : 6 key × 2 ตัวเลือก ; ผ่านแล้วต้องมีแหล่งราคาเวลาจริงตอน 20:30 (Yahoo) ก่อนใช้จริง

ผล (รัน 2026-12-03 ; มีค่า after 538–542 วัน จาก ~800) : ไม่ผ่านทุก key → คงเดิม แต่ 48 ชม. ใกล้ผ่าน
   corr(after WTI, ราคาต่ำสุดตลาดจริง) : 24 ชม. +0.13 (ดีเซล) / +0.09 (G95) ; 48 ชม. +0.19 / +0.16 ; 16 ชม. +0.14 / +0.07
   24 ชม. และ 16 ชม. : AUC เท่าเดิมหรือลดเล็กน้อย (เช่น ดีเซล 24 ชม. 0.801 → 0.800)
   48 ชม. : ดีเซล 0.707 → W 0.711 / B 0.713 (ครึ่งแรก 0.701 → 0.73 แต่ครึ่งหลัง 0.709 → 0.696 ✗) ;
            G95 0.672 → W 0.680 / B 0.687 (AUC ✓ ทั้งสองครึ่ง) แต่ฟันธงถูกลดเล็กน้อย (ปัดเป็น 60% เท่ากัน) → เกณฑ์ 2 ✗
   การตีความ : น้ำมันดิบหลัง MOPS ปิดมีสัญญาณจริงสำหรับราคา 2 วันข้างหน้า (ตรงกับสมมติฐานเจ้าของระบบ) แต่ยังอ่อน ;
     24 ชม. ไม่ช่วย เพราะราคาคืนนี้–พรุ่งนี้ถูกกำหนดด้วย MOPS วันนี้และประกาศผู้ค้าไปแล้ว

ใช้: python exp_crude_intraday.py <data_dir สัญญาณที่รวมแล้ว> <CL_1h.csv> <BZ_1h.csv>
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
KEYS = (("B7_H24", "B7", 24, "v1s"), ("G95_H24", "G95", 24, "v2"), ("B7_H48", "B7", 48, "v1s"), ("G95_H48", "G95", 48, "v2"),
        ("B7_T16", "B7", 16, "v2p"), ("G95_T16", "G95", 16, "v2p"))
FROM_BAR, TO_BAR = 14, 19


def after_move(path) -> pd.Series:
    h = pd.read_csv(path, parse_dates=["start"])
    h["day"], h["hr"] = h.start.dt.normalize(), h.start.dt.hour
    out = {}
    for day, g in h.groupby("day"):
        a, b = g[g.hr <= FROM_BAR], g[(g.hr <= TO_BAR) & (g.hr > FROM_BAR)]
        if len(a) and len(b):
            out[day] = float(np.clip(100 * (b.close.iloc[-1] / a.close.iloc[-1] - 1), -10, 10))
    return pd.Series(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("wti")
    ap.add_argument("brent")
    a = ap.parse_args()
    w, b = after_move(a.wti), after_move(a.brent)
    print(f"WTI after : {len(w)} วัน ; |เฉลี่ย| {w.abs().mean():.2f}% ; Brent {len(b)} วัน ; corr W/B {w.corr(b):.2f}")
    prices, tables = F.load(a.data_dir)
    book = S.PriceBook(prices)
    out = []
    for key, fuel, hz, kind in KEYS:
        df = F.build_outlook_dataset(book, tables, fuel, hz, M.OUTLOOK_REF_HOUR, v2=(kind != "v1s"))
        days = pd.to_datetime(df.date).dt.normalize()
        fw, fb = w.reindex(days).fillna(0.0).to_numpy(), b.reindex(days).fillna(0.0).to_numpy()
        y = df.y.to_numpy()
        X0 = X.base_matrix(df, kind)
        tiers = hz in (24, 48)
        allm = np.ones(len(y), bool)
        c0, pr0, pf0 = X.wf(X0, y, tiers)
        a0, s0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm)
        cw = np.corrcoef(fw[fw != 0], y[fw != 0])[0, 1]
        print(f"\n== {key} : {len(y)} วัน ; มีค่า after {int((fw != 0).sum())} วัน ; corr(after WTI, ราคาจริง) {cw:+.2f}")
        print(f"   เดิม AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f}) ; {X.fmt(s0)}")
        res = {"key": key, "pass": {}}
        for var, extra in (("W", fw), ("B", fb)):
            c1, pr1, pf1 = X.wf(np.column_stack([X0, extra]), y, tiers)
            a1, s1 = X.auc3(y, pr1, pf1), X.stats(y, c1, allm)
            ok1 = a1[0] - a0[0] >= 0.01 and a1[1] >= a0[1] and a1[2] >= a0[2]
            ok2 = (not s1["n"] or not s0["n"]) or (s1["right"] >= s0["right"] and s1["wrong"] <= s0["wrong"] + 0.01)
            res["pass"][var] = (ok1 and ok2, a1[0])
            print(f"   {var}: AUC {a1[0]:.3f} (ครึ่ง {a1[1]:.3f}/{a1[2]:.3f}) [{'✓' if ok1 else '✗'}] ; {X.fmt(s1)} [{'✓' if ok2 else '✗'}]"
                  f" → {'ผ่าน' if ok1 and ok2 else 'ไม่ผ่าน'}")
        out.append(res)
    print("\n== สรุป : " + " ; ".join(f"{r['key']} " + ("/".join(v for v, (ok, _) in r["pass"].items() if ok) or "คงเดิม") for r in out))


if __name__ == "__main__":
    main()
