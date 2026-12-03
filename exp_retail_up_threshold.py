"""
การทดลอง: เกณฑ์ทาย "ขึ้น" ของราคาปลีก G95 ต่ำกว่า 35%

ที่มา (3/12/2026) : โมเดลมักให้โอกาสขึ้นสูงกว่าปกติในวันที่ขึ้นจริง แต่ไม่ถึง 35% (เช่น ต.ค. 2026 10–52% ; 3/12 15–28%)
   และกฎ "โอกาสไม่ปรับ >= 60% → ทายนิ่ง" (FLAT_P) ทำให้โอกาสขึ้นระดับ 20–35% ไม่มีทางเป็นคำทาย "ขึ้น" ; เจ้าของระบบสั่งให้ทดลอง

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูล/ความน่าจะเป็น : walk-forward ของโมเดลที่ใช้จริง (exp_retail_mm.py : ฝั่งขึ้น BASE , ฝั่งลง G95 + ระดับกองทุน + ล็อก)
  กฎใหม่ R(T) : ทาย "ขึ้น" เมื่อ โอกาสขึ้น >= T และ โอกาสขึ้น − โอกาสลง >= 0.15 (ไม่สนกฎ FLAT_P) ; นอกนั้นใช้ decide() เดิม
  T ที่ทดสอบ : 0.20 , 0.25 , 0.30 (เดิม = decide() : 0.35 และ FLAT_P 0.60)
  ผ่าน (ทุกข้อ ; ทั้งช่วงทดสอบ) :
     1) วันที่ขึ้นจริงที่ทาย "ขึ้น" ถูก เพิ่ม >= 3 วัน
     2) ความแม่นของคำทาย "ขึ้น" (ถูก / ทายขึ้นทั้งหมด) ไม่ต่ำกว่าเดิมเกิน 5 จุด ทั้งช่วงและปี 2026
     3) ทาย "ขึ้น" แต่ไม่ขึ้นจริง ไม่เกิน 3 ครั้งต่อ 100 วัน
     4) ทาย "ขึ้น" แต่ราคาลงจริง (ผิดทิศ) เพิ่มไม่เกิน 1 ครั้ง
  ผ่านหลายค่า → จับได้มากสุด (เท่ากัน เลือก T สูงกว่า)
  รายงานเพิ่ม (ไม่ใช่เกณฑ์) : ใช้กับความน่าจะเป็นของ A2F ช่วง พ.ค.–ธ.ค. 2026 (ฝึกปี 2026 ; walk-forward)
  ข้อควรระวัง : วันขึ้นจริงมีน้อย (ทั้งช่วงทดสอบ 33 วัน) ; ปรับเกณฑ์อย่างเดียวไม่เปลี่ยนความน่าจะเป็น (Brier เท่าเดิม)

ผล (รัน 2026-12-03 ; G95 408 วันทดสอบ ขึ้นจริง 33) : ไม่ผ่านทุกค่า → คงเดิม (กับโมเดลที่ใช้)
   เดิม : ทายขึ้น 13 ถูก 4 (31%) ; T=0.30 : 16 ถูก 5 ; T=0.25 : 20 ถูก 6 (ทายขึ้นแต่ไม่ขึ้น 3.4/100 วัน ✗) ; T=0.20 : 21 ถูก 6
   → ลดเกณฑ์อย่างเดียวจับได้เพิ่มเพียง 1–2 วัน และทายผิดเพิ่ม (ความน่าจะเป็นของโมเดลที่ใช้แยกวันขึ้นไม่ดีพอ)
   รายงานเพิ่ม พ.ค.–ธ.ค. 2026 (ขึ้นจริง 11 วัน ; ดูหลังเห็นผล) : A2F เดิม ทายขึ้น 2 ถูก 2 ; A2F T=0.25 ทายขึ้น 4 ถูก 3 ผิด 1 ;
     โมเดลที่ใช้ทุกค่า T จับได้ไม่เกิน 2
   → เจ้าของระบบ 3/12/2026 : บันทึกคำทาย A2F ที่เกณฑ์ 25% คู่ขนาน (RetailFcLog a2f_call25) วัดด้วยผลจริงเดินหน้า

ใช้: python exp_retail_up_threshold.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_retail_fund_level as XF
import exp_retail_mm as XM
import fit_model as F
import model as M
import retail_forecast as RF

warnings.filterwarnings("ignore")
TS = (0.20, 0.25, 0.30)
GAP = 0.15


def rule(pu, pdn, T):
    k = np.where(pu + pdn > 0.98, 0.98 / (pu + pdn), 1.0)
    u, d = pu * k, pdn * k
    out = []
    for a, b in zip(d, u):
        if np.isnan(b):
            out.append("")
        elif T is not None and b >= T and b - a >= GAP:
            out.append("ขึ้น")
        else:
            out.append(RF.decide({"ลง": a, "นิ่ง": 1 - b - a, "ขึ้น": b}))
    return np.array(out)


def stats(c, cls, m):
    up = (c == "ขึ้น") & m
    return {"days": int(m.sum()), "calls": int(up.sum()), "hit": int((up & (cls == "ขึ้น")).sum()),
            "false": int((up & (cls != "ขึ้น")).sum()), "wrong": int((up & (cls == "ลง")).sum()), "ups": int(((cls == "ขึ้น") & m).sum())}


def fmt(s):
    prec = s["hit"] / s["calls"] if s["calls"] else float("nan")
    return (f"ทายขึ้น {s['calls']:>2} ครั้ง ถูก {s['hit']:>2} (แม่น {prec:.0%}) | จับได้ {s['hit']}/{s['ups']} | "
            f"ทายขึ้นแต่ไม่ขึ้น {s['false']} ({100 * s['false'] / max(s['days'], 1):.1f}/100 วัน) | ผิดทิศ {s['wrong']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    a = ap.parse_args()
    _, tables = F.load(a.data_dir)
    fx = tables.fund.issue_no.astype(str).str.split(".").str[0].eq("203")
    tables.fund.loc[fx, "effective_date"] = pd.Timestamp("2026-12-03")
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    d = XM.dataset(tables, eppo, "G95")
    fl = XF.dataset(tables, eppo, "G95")
    y, days = d.y.to_numpy(), pd.to_datetime(d.day)
    yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
    cls = np.where(yu == 1, "ขึ้น", np.where(yd == 1, "ลง", "นิ่ง"))
    Xb = np.vstack(d.x)
    fz = np.clip(np.where(np.isnan(d.fund), np.nanmedian(d.fund), d.fund), *RF.FUND_CLIP)
    pdn = XM.wf(np.column_stack([Xb, fz]), yd, RF.DOWN_LOCK, RF.SIGNAL_FEATURES + ("fund",))
    pu = XM.wf(Xb, yu)
    ok = ~np.isnan(pu)
    masks = {"ทั้งช่วง": ok, "ปี 2026": ok & (days.dt.year == 2026).to_numpy()}
    print(f"== G95 : ทดสอบ {int(ok.sum())} วัน ; ขึ้นจริง {int(yu[ok].sum())} (ปี 2026 {int(yu[masks['ปี 2026']].sum())})")
    res = {}
    for T in (None,) + TS:
        c = rule(pu, pdn, T)
        res[T] = {n: stats(c, cls, m) for n, m in masks.items()}
        for n in masks:
            print(f"   {'เดิม' if T is None else f'T={T:.2f}':<6} [{n:<8}] {fmt(res[T][n])}")
    b = res[None]
    prec = lambda s: s["hit"] / s["calls"] if s["calls"] else 0.0
    passed = []
    for T in TS:
        r = res[T]
        c1 = r["ทั้งช่วง"]["hit"] - b["ทั้งช่วง"]["hit"] >= 3
        c2 = all(prec(r[n]) >= prec(b[n]) - 0.05 for n in masks)
        c3 = 100 * r["ทั้งช่วง"]["false"] / r["ทั้งช่วง"]["days"] <= 3.0
        c4 = r["ทั้งช่วง"]["wrong"] - b["ทั้งช่วง"]["wrong"] <= 1
        ok_t = c1 and c2 and c3 and c4
        print(f"   T={T:.2f}: เกณฑ์ {''.join('✓' if c else '✗' for c in (c1, c2, c3, c4))} → {'ผ่าน' if ok_t else 'ไม่ผ่าน'}")
        if ok_t:
            passed.append(T)
    best = max(passed, key=lambda T: (res[T]["ทั้งช่วง"]["hit"], T)) if passed else None
    print(f"\n== สรุป : {'คงเดิม' if best is None else f'ใช้ T = {best:.2f}'}")
    # รายงานเพิ่ม : A2F (ฝึกปี 2026 ; walk-forward ภายในปี 2026) ช่วง พ.ค.–ธ.ค. 2026
    idx = np.flatnonzero((days.dt.year == 2026).to_numpy())
    Xa = np.column_stack([np.vstack(d.a2x), fl.f1.to_numpy()])
    pa = np.full(len(y), np.nan)
    i = 60
    while i < len(idx):
        j = min(i + 20, len(idx))
        pa[idx[i:j]] = M.predict_proba(M.fit_logistic(Xa[idx[:i]], yu[idx[:i]]), Xa[idx[i:j]])
        i = j
    post = (days >= "2026-05-01").to_numpy() & ~np.isnan(pa) & ok
    print("   [รายงานเพิ่ม] พ.ค.–ธ.ค. 2026 :")
    for name, p in (("โมเดลที่ใช้", pu), ("A2F", pa)):
        for T in (None,) + TS:
            print(f"      {name:<11} {'เดิม' if T is None else f'T={T:.2f}':<6} {fmt(stats(rule(p, pdn, T), cls, post))}")


if __name__ == "__main__":
    main()
