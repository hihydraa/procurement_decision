"""
การทดลองซ้ำ: WTI / Brent ในโมเดลแนวโน้มราคาหน้าคลัง ด้วยข้อมูลรายวันที่เจ้าของระบบดึงให้ (Investing.com)

ที่มา (3/12/2026) : exp_crude.py ใช้แหล่งในระบบ (Trend Mops + Entry_WTI + CrudeLog) แล้วไม่ผ่าน ; เจ้าของระบบเชื่อว่า
   "ต้องมีความสัมพันธ์บางอย่างกับราคา Jobber" จึงดึงไฟล์ WTI futures และ Brent ETF (BRNT) รายวัน ม.ค. 2024–3 ธ.ค. 2026 ให้
   ดูความสัมพันธ์ก่อนตั้งเกณฑ์ (ราคาปิดของวันซื้อขายสหรัฐ d รู้ตอนเช้าวัน d+1 ของไทย) — การเปลี่ยนรายวันของน้ำมันดิบ
   เทียบราคาต่ำสุดตลาด 20:30 → 20:30 :
     ดีเซล WTI : วันที่รู้ +0.07 | วันถัดไป +0.19 | +2 −0.05 | +3 +0.01 ; Brent +0.11 | +0.12 | −0.05 | +0.01
     G95  WTI : +0.06 | +0.23 | +0.10 | +0.11 ; Brent +0.11 | +0.19 | +0.08 | +0.09
     MOPS ปิดวัน t : วันถัดไป +0.55 (ดีเซล) / +0.56 (G95) แล้วหายไป
   → น้ำมันดิบคืนวัน d มีผลกับราคา Jobber ที่เปลี่ยนคืนวัน d+1 → d+2 (≈ 2 วันปฏิทินตามที่เจ้าของระบบคาด) แต่อ่อนกว่า MOPS มาก
     และน่าจะส่งผ่าน MOPS ของวัน d+1 ซึ่งโมเดลมีแล้ว

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ตัวแปร ณ 20:30 วัน t (ใช้ราคาปิดที่รู้แล้ว = วันซื้อขายสหรัฐ <= t−1) :
     r1 = % เปลี่ยนวันล่าสุด ; r2 = % เปลี่ยน 2 วัน ; r5 = % เปลี่ยน 5 วัน (ตัด ±10/±15/±25)
  ตัวเลือก : W = เดิม + WTI r1, r2 ; B = เดิม + Brent r1, r2 ; WT = เดิม + WTI r5 (แนวโน้มช้า)
  key : ดีเซล/G95 × 24 ชม. และ 48 ชม. (exp_crude.KEYS) ; เกณฑ์เดียวกับ exp_crude.py
     (AUC เฉลี่ย +0.01 และไม่แย่ลงทั้งสองครึ่ง ; ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด)
  ข้อควรระวัง : Brent เป็นราคา ETF (มีผลการต่ออายุสัญญา) ใช้เฉพาะ % เปลี่ยน ; ทดสอบ 3 ตัว × 4 key

ผล (รัน 2026-12-03 ; 798–802 วัน) : ไม่ผ่านทุก key ทุกตัวเลือก → คงเดิม
   24 ชม. : ดีเซล 0.801 → W 0.802 / B 0.801 / WT 0.798 ; G95 0.781 → 0.783 / 0.782 / 0.781
   48 ชม. : ดีเซล 0.707 → 0.701 / 0.704 / 0.698 (ฟันธงถูก 61% → 63–64% แต่ AUC ลด) ; G95 0.672 → 0.676 / 0.673 / 0.673
   กลไก : น้ำมันดิบคืนวัน d อธิบาย MOPS สิงคโปร์ที่ปิดวัน d+1 (ดูผลในข้อความ PR) และโมเดลมี MOPS ปิดล่าสุดอยู่แล้ว
     → ความสัมพันธ์กับราคา Jobber มีจริง (≈ 2 วันปฏิทิน) แต่เป็นข้อมูลชุดเดียวกับ MOPS จึงไม่ทำให้ทายแม่นขึ้น ;
     ช่วงเดียวที่ยังไม่ทดสอบคือน้ำมันดิบขยับ 15:30–20:30 (ต้องใช้ราคารายชั่วโมง)

ใช้: python exp_crude2.py <data_dir สัญญาณที่รวมแล้ว> <wti.csv> <brent.csv>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_crude as XC
import exp_headsup_rate as X
import fit_model as F
import model as M
import signals as S

warnings.filterwarnings("ignore")


def load(path) -> pd.Series:
    d = pd.read_csv(path)
    s = pd.Series(pd.to_numeric(d.Price, errors="coerce").to_numpy(), index=pd.to_datetime(d.Date, format="%m/%d/%Y")).dropna().sort_index()
    s.index = s.index + pd.Timedelta(days=1)                # ราคาปิดวันซื้อขายสหรัฐ d รู้ตอนเช้าวัน d+1 (ไทย)
    return s[~s.index.duplicated(keep="last")]


def feats(s: pd.Series, days) -> pd.DataFrame:
    idx = s.index.values
    rows = []
    for d in days:
        k = np.searchsorted(idx, np.datetime64(pd.Timestamp(d)), side="right") - 1
        if k < 5 or (pd.Timestamp(d) - pd.Timestamp(idx[k])).days > 5:
            rows.append((0.0, 0.0, 0.0))
            continue
        v = s.iloc[k]
        rows.append((np.clip(100 * (v / s.iloc[k - 1] - 1), -10, 10), np.clip(100 * (v / s.iloc[k - 2] - 1), -15, 15),
                     np.clip(100 * (v / s.iloc[k - 5] - 1), -25, 25)))
    return pd.DataFrame(rows, columns=["r1", "r2", "r5"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("wti")
    ap.add_argument("brent")
    a = ap.parse_args()
    wti, brent = load(a.wti), load(a.brent)
    print(f"WTI {len(wti)} วัน ; Brent {len(brent)} วัน")
    prices, tables = F.load(a.data_dir)
    book = S.PriceBook(prices)
    out = []
    for key, fuel, hz, kind in XC.KEYS:
        df = F.build_outlook_dataset(book, tables, fuel, hz, M.OUTLOOK_REF_HOUR, v2=(kind != "v1s"))
        days = pd.to_datetime(df.date)
        fw, fb = feats(wti, days), feats(brent, days)
        y = df.y.to_numpy()
        X0 = X.base_matrix(df, kind)
        allm = np.ones(len(y), bool)
        c0, pr0, pf0 = X.wf(X0, y, True)
        a0, s0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm)
        print(f"\n== {key} : {len(y)} วัน ; เดิม AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f}) ; {X.fmt(s0)}")
        res = {"key": key, "pass": {}}
        for var, extra in (("W", fw[["r1", "r2"]].to_numpy()), ("B", fb[["r1", "r2"]].to_numpy()), ("WT", fw[["r5"]].to_numpy())):
            c1, pr1, pf1 = X.wf(np.column_stack([X0, extra]), y, True)
            a1, s1 = X.auc3(y, pr1, pf1), X.stats(y, c1, allm)
            ok1 = a1[0] - a0[0] >= 0.01 and a1[1] >= a0[1] and a1[2] >= a0[2]
            ok2 = (not s1["n"] or not s0["n"]) or (s1["right"] >= s0["right"] and s1["wrong"] <= s0["wrong"] + 0.01)
            res["pass"][var] = (ok1 and ok2, a1[0])
            print(f"   {var:<2}: AUC {a1[0]:.3f} (ครึ่ง {a1[1]:.3f}/{a1[2]:.3f}) [{'✓' if ok1 else '✗'}] ; {X.fmt(s1)} [{'✓' if ok2 else '✗'}]"
                  f" → {'ผ่าน' if ok1 and ok2 else 'ไม่ผ่าน'}")
        out.append(res)
    print("\n== สรุป : " + " ; ".join(f"{r['key']} " + ("/".join(v for v, (ok, _) in r["pass"].items() if ok) or "คงเดิม") for r in out))


if __name__ == "__main__":
    main()
