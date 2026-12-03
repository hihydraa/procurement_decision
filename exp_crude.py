"""
การทดลอง: WTI / Brent ในโมเดลแนวโน้มราคาหน้าคลัง (Jobber) — สมมติฐานเจ้าของระบบ : "น้ำมันดิบมีผลต่อราคาของไทยในอีก 2 วัน"

ที่มา (3/12/2026) : ดูทีละตัวแปร ก.พ.–ธ.ค. 2026 : WTI เปลี่ยนเมื่อคืน สัมพันธ์กับราคาต่ำสุดตลาด 24 ชม. ข้างหน้า +0.28 (ดีเซล) / +0.33 (G95)
   แต่เมื่อรู้ MOPS ปิดวันนี้แล้ว R² เพิ่มเพียง 0.001–0.002 ; ยกเว้นดีเซลช่วง 20:30 → 08:30 (0.147 → 0.181) ;
   WTI ของคืนนี้สัมพันธ์กับราคา 2 วันข้างหน้า +0.28–0.29 (ส่งผ่าน MOPS วันถัดไป) ; เจ้าของระบบสั่งให้ทดลอง

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูลน้ำมันดิบ (ระดับราคาที่รู้แล้ว ณ 20:30 ของวัน t) — Twelve Data แผนฟรีไม่มี WTI/Brent และเข้า FRED ไม่ได้ จึงรวมแหล่งในระบบ :
     WTI  : ข้อความ Trend Mops ในกลุ่มไลน์ (ราคาช่วงบ่าย ; ก.ค. 2024–6 มี.ค. 2026) ต่อด้วย Entry_WTI (บันทึกรายวัน ; ตั้งแต่ 17 ก.พ. 2026)
     Brent: Trend Mops (ถึง 6 มี.ค. 2026) + CrudeLog (ราคาปิด ; ตั้งแต่ 21 ต.ค. 2026) ; ช่วงที่ไม่มี Brent ใช้การเปลี่ยนของ WTI แทน
     r1 = % เปลี่ยนจากค่าที่รู้ครั้งก่อน ; r2 = % เปลี่ยน 2 ค่าย้อนหลัง (ตัด ±10) ; ไม่มีข้อมูลวันนั้น = 0
  เป้าหมาย : ราคาต่ำสุดตลาดของผู้ค้า 24 ชม. และ 48 ชม. หลัง 20:30 (โมเดลแนวโน้มที่ใช้จริง ; exp_headsup_rate.wf)
  ตัวเลือก : W = เดิม + WTI r1 , r2 ; B = เดิม + Brent r1 , r2
  ผ่าน (ต่อ key) = AUC เฉลี่ย (ขึ้น/ลง) +0.01 และไม่แย่ลงทั้งสองครึ่ง ; ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด
  สมมติฐานหลัก = key 48 ชม. ; ผ่านทั้งคู่ → AUC สูงกว่า (ห่าง < 0.005 เลือก W)
  ข้อควรระวัง : แหล่งข้อมูลต่างกันตามช่วง (ราคาระหว่างวัน vs ราคาที่บันทึกรายวัน) ; Brent ขาด มี.ค.–ต.ค. 2026 ;
     ราคาที่บันทึกใน Trend Mops เป็นช่วงบ่ายก่อน MOPS ปิด ส่วนใหญ่จึงซ้ำกับ MOPS

ผล (รัน 2026-12-03 ; 798–802 วัน ก.ค. 2024–พ.ย. 2026 ; มีข้อมูล WTI ทุกวัน) : ไม่ผ่านทุก key → คงเดิม
   24 ชม. : ดีเซล AUC 0.801 → W 0.802 / B 0.801 ; G95 0.781 → 0.783 / 0.781 (ฟันธงถูก G95 ลด 63% → 61%)
   48 ชม. (สมมติฐานหลัก) : ดีเซล 0.707 → 0.691 / 0.690 (แย่ลง) ; G95 0.672 → 0.673 / 0.670
   การตีความ : น้ำมันดิบที่รู้แล้ว ณ 20:30 (ราคาช่วงบ่าย/ราคาปิดเมื่อคืน) ถูกสะท้อนใน MOPS ที่ปิดวันนี้แล้ว จึงไม่เพิ่มข้อมูล
     ผลต่อราคาไทยใน 2 วันมีจริง แต่มาจากการขยับของน้ำมันดิบ "คืนนี้" (หลัง 20:30) ซึ่งยังไม่รู้ตอนตัดสินใจ
     → ส่วนที่อาจใช้ได้มีเพียงการขยับช่วง 15:30–20:30 (หลัง MOPS ปิด) ซึ่งต้องใช้ราคารายชั่วโมง (ยังไม่มีแหล่งข้อมูลฟรี)

ใช้: python exp_crude.py <data_dir สัญญาณที่รวมแล้ว> <trend.csv> <entry_wti.csv> <crudelog.csv>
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
KEYS = (("B7_H24", "B7", 24, "v1s"), ("G95_H24", "G95", 24, "v2"), ("B7_H48", "B7", 48, "v1s"), ("G95_H48", "G95", 48, "v2"))


def level_series(trend_path, wti_path, crude_path):
    t = pd.read_csv(trend_path)
    t = t[t.kind.astype(str).str.upper().eq("TREND") & t.wti.notna()]
    t["day"] = pd.to_datetime(t.msg_date)
    tw = t.groupby("day").wti.first()
    tb = t.groupby("day").brent.first()
    e = pd.read_csv(wti_path)
    ew = pd.Series(pd.to_numeric(e.Price, errors="coerce").to_numpy(), index=pd.to_datetime(e.Date, format="%m/%d/%Y")).dropna()
    ew = ew[~ew.index.duplicated(keep="last")]
    wti = pd.concat([tw[tw.index < ew.index.min()], ew]).sort_index()
    c = pd.read_csv(crude_path)
    cb = pd.Series(pd.to_numeric(c.brent, errors="coerce").to_numpy(), index=pd.to_datetime(c.msg_date)).dropna()
    cb = cb[~cb.index.duplicated(keep="last")]
    brent = pd.concat([tb, cb[cb.index > tb.index.max()]]).sort_index()
    return wti, brent


def changes(s: pd.Series, days, gap_days=5) -> pd.DataFrame:
    """ณ วัน d : ค่าล่าสุดที่วันที่ <= d เทียบค่าก่อนหน้า 1 และ 2 จุด ; ค่าล่าสุดเก่ากว่า gap_days = ไม่มีข้อมูล (NaN)"""
    idx = s.index.values
    out = []
    for d in days:
        k = np.searchsorted(idx, np.datetime64(pd.Timestamp(d)), side="right") - 1
        if k < 2 or (pd.Timestamp(d) - pd.Timestamp(idx[k])).days > gap_days:
            out.append((np.nan, np.nan))
            continue
        v = s.iloc[k]
        out.append((100 * (v / s.iloc[k - 1] - 1), 100 * (v / s.iloc[k - 2] - 1)))
    return pd.DataFrame(out, columns=["r1", "r2"]).clip(-10, 10)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("trend")
    ap.add_argument("entry_wti")
    ap.add_argument("crudelog")
    a = ap.parse_args()
    wti, brent = level_series(a.trend, a.entry_wti, a.crudelog)
    print(f"WTI {wti.index.min():%Y-%m-%d} ถึง {wti.index.max():%Y-%m-%d} ({len(wti)} วัน) ; Brent {brent.index.min():%Y-%m-%d} ถึง "
          f"{brent.index.max():%Y-%m-%d} ({len(brent)} วัน ; ขาดช่วงที่ห่างที่สุด {brent.index.to_series().diff().dt.days.max():.0f} วัน)")
    prices, tables = F.load(a.data_dir)
    book = S.PriceBook(prices)
    out = []
    for key, fuel, hz, kind in KEYS:
        df = F.build_outlook_dataset(book, tables, fuel, hz, M.OUTLOOK_REF_HOUR, v2=(kind != "v1s"))
        days = pd.to_datetime(df.date)
        cw = changes(wti, days)
        cb = changes(brent, days)
        cb = cb.where(cb.notna(), cw)                                     # Brent ขาด → ใช้ WTI แทน
        cov_w = float(cw.r1.notna().mean())
        cw, cb = cw.fillna(0.0), cb.fillna(0.0)
        y = df.y.to_numpy()
        X0 = X.base_matrix(df, kind)
        tiers = hz in (24, 48)
        allm = np.ones(len(y), bool)
        c0, pr0, pf0 = X.wf(X0, y, tiers)
        a0, s0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm)
        print(f"\n== {key} : {len(y)} วัน ({days.min():%Y-%m-%d} ถึง {days.max():%Y-%m-%d}) ; มีข้อมูล WTI {cov_w:.0%} ของวัน")
        print(f"   เดิม AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f}) ; {X.fmt(s0)}")
        res = {"key": key, "pass": {}}
        for var, extra in (("W", cw.to_numpy()), ("B", cb.to_numpy())):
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
