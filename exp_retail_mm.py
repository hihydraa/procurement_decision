"""
การทดลอง: ค่าการตลาด (เทียบค่ากลาง 30 วัน) + ต้นทุนหน้าโรงกลั่นเปลี่ยนใน 5 วัน ในโมเดลราคาปลีก ทั้งฝั่งขึ้นและฝั่งลง ทั้ง G95 และดีเซล

ที่มา (3/12/2026) : เจ้าของระบบถามว่า "ถ้าให้ความสำคัญเรื่องกองทุน ค่าการตลาด เป็นตัวเลข จะแม่นขึ้นหรือไม่"
   ดูทีละตัวแปร (ไม่ใช่ walk-forward) : ค่าการตลาด − มัธยฐาน 30 ไฟล์ก่อน → G95 ขึ้นวันถัดไป AUC 0.79 / ลง 0.75 ; ดีเซล 0.59 / 0.59
   ต้นทุนหน้าโรงกลั่น 5 วัน : G95 0.70 / 0.68 ; ดีเซล 0.70 / 0.68 ; กองทุน (ระดับ/การเปลี่ยน) บอกได้น้อย
   exp_retail_down_eppo.py (26/11) เคยใส่สองตัวนี้เฉพาะฝั่งลง : G95 AUC ลงดีขึ้นแต่ Brier ปี 2026 และทายลงผิดแย่ลง ; ดีเซลแย่ลง
     (หมายเหตุ : บันทึกครั้งนั้นว่า "mm_dev แทบเป็น 0 ทุกวัน" ไม่ถูก — ค่าการตลาดเปลี่ยนรายวันเฉลี่ย 0.2–0.4 บาท ตรวจซ้ำ 3/12/2026)
   เวลาที่ไฟล์ EPPO ของวันนั้นเข้าระบบ (log ของ update_dashboard 26/10–2/12/2026) : วันทำการพบไฟล์จริงในวันเดียวกัน 22 วัน
     ทั้งหมดก่อน 20:30 (เร็วสุด 09:10 ช้าสุด 19:39 ส่วนใหญ่ 12:00–15:00) ; เสาร์–อาทิตย์ไม่มีไฟล์ (ไม่มีคู่วันให้ทาย) ;
     ช่วง 31/10–9/11 ไม่มีไฟล์ (ฝั่ง EPPO) → ใช้ได้กับคำทายรอบ 21:30

เทมเพลต (ตั้งก่อนรัน 2026-12-03 ; เจ้าของระบบสั่งให้เริ่ม)
  ข้อมูล : เหมือน exp_retail_g95_up.py (สัญญาณ + EPPO ถึง 2/12/2026)
  ตัวแปรใหม่ (จากไฟล์ EPPO ของวัน t) : mm_dev = ค่าการตลาด − มัธยฐานของ 30 ไฟล์ก่อนหน้า (ตัด ±3) ; exref_d5 = ราคาหน้าโรงกลั่น − 5 ไฟล์ก่อน (ตัด ±5)
  ตัวเลือก (ต่อชนิด ต่อฝั่ง) : BASE = โมเดลที่ใช้จริง (ฝั่งลง G95 มีระดับกองทุน + ล็อก fund_next) ; E = BASE + mm_dev + exref_d5
     G95 ฝั่งขึ้นเพิ่ม : A2 (เงาที่บันทึกอยู่) และ A2E = A2 + mm_dev + exref_d5
  การทดสอบ : walk-forward ขยายหน้าต่าง ฝึกขั้นต่ำ 150 คู่วัน ก้าว 30 ; คำทาย decide() ใช้ฝั่งขึ้น/ลงของตัวเลือกเดียวกัน (ฝั่งที่ไม่ได้ทดสอบใช้ BASE)
  ผ่าน (ต่อชนิด ต่อฝั่ง ทุกข้อ ; เทียบกับ BASE) :
     1) AUC เพิ่ม >= 0.02 ทั้งช่วง และไม่แย่ลงทั้งครึ่งแรกและครึ่งหลัง
     2) Brier (ขยับ/ไม่ขยับ ฝั่งนั้น) ไม่แย่ลงทั้งช่วงและปี 2026
     3) ทายฝั่งนั้นผิด (โอกาส >= 0.35 แต่ไม่ขยับจริง) เพิ่มไม่เกิน 2 จุดของจำนวนวัน
     4) วันที่ขยับจริงฝั่งนั้นที่ decide() ทายถูก มากขึ้น
  G95 ฝั่งขึ้นผ่านหลายตัว → AUC สูงสุด (ห่าง < 0.005 เลือกตัวที่ง่ายกว่า : E < A2 < A2E)
  ข้อควรระวัง : ตัวแปรเลือกจากการดูทั้งชุดข้อมูลก่อน (ดูทีละตัวแปรวันนี้) จึงมองดีเกินจริงได้ ; ทดสอบหลายตัวพร้อมกันจึงต้องผ่านทุกข้อ

ผล (รัน 2026-12-03 ; ดีเซล 407 / G95 408 วันทดสอบ) : ไม่ผ่านทุกชนิดทุกฝั่ง → คงเดิม
   G95 ขึ้น : AUC 0.606 → E 0.778 ✓ แต่ Brier แย่ลง (0.0751 → 0.0776 ; ปี 2026 0.0915 → 0.1035) ✗ ; จับได้ 4 → 7
   G95 ลง  : AUC 0.637 → 0.746 ✓ แต่ Brier ปี 2026 แย่ลง (0.1456 → 0.1492) ✗ ; จับได้ 2 → 10 ; ทายลงผิด 3.2% → 4.9%
   ดีเซล ขึ้น/ลง : AUC ไม่เพิ่มถึงเกณฑ์ (0.884 → 0.855 ; 0.807 → 0.794) ✗
   A2 / A2E (G95 ขึ้น) ไม่ผ่าน
   สาเหตุหลัก : ผลดีมาจากปี 2024–2025 (ครึ่งแรก G95 ขึ้น AUC 0.479 → 0.887) แต่ปี 2026 แย่ลง เพราะ
     ตั้งแต่ ~พ.ค. 2026 ค่าการตลาดในไฟล์ EPPO ถูกตรึงเกือบคงที่ (G95 ≈ 3.35 , ดีเซล ≈ 2.00 บาท/ลิตร ; ต.ค.–พ.ย. 2026 mm_dev ≈ 0 แทบทุกวัน)
     → ค่าการตลาดในไฟล์ไม่สะท้อนแรงบีบของตลาดในช่วงนี้แล้ว (และ ส.ค. 2026 ไม่มีข้อมูล EPPO ในชีท)
   ข้อสังเกต (ไม่ใช่เกณฑ์) : วันที่ค่าการตลาด G95 หลุดต่ำกว่า ~3.30 ในช่วงตรึง มักตามด้วยปลีกขยับใน 1–2 วัน
     (5/18 → +0.85 , 1/10 , 4/10 , 8/10 , 20/10 → ขึ้น ; 1/12 = 3.06 → 3/12 +0.75) แต่บางวันตามด้วยลง (7/5 , 28/5 , 14/6 , 10/11) ตัวอย่างยังน้อย
   ทดลองซ้ำ : ถ้าการตรึงค่าการตลาดสิ้นสุด หรือเก็บตัวอย่าง "หลุดจากค่าตรึง" ได้ >= 20 ครั้ง (ตั้งเกณฑ์ใหม่ก่อนรัน)

ใช้: python exp_retail_mm.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import fit_model as F
import model as M
import retail_forecast as RF

warnings.filterwarnings("ignore")
MIN_TRAIN, STEP = 150, 30
FALSE_TOL = 0.02


def dataset(tables, eppo, fuel):
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    mm, ex = g.mm.astype(float), g.exref.astype(float)
    mm_dev = (mm - mm.shift(1).rolling(30, min_periods=10).median()).clip(-3, 3)
    ex_d5 = (ex - ex.shift(5)).clip(-5, 5)
    rows = []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index:
            continue
        x = RF.a2_vector(tables, fuel, day)                    # SIGNAL_FEATURES + rate_up + push
        rows.append({"day": day, "y": float(g.retail[nxt] - r.retail), "x": x[:len(RF.SIGNAL_FEATURES)], "a2x": x,
                     "fund": float(r.fund) if pd.notna(r.fund) else np.nan,
                     "mm_dev": float(mm_dev[day]) if pd.notna(mm_dev[day]) else 0.0, "exref_d5": float(ex_d5[day]) if pd.notna(ex_d5[day]) else 0.0})
    return pd.DataFrame(rows)


def wf(Xm, y, lock=None, names=None):
    p = np.full(len(y), np.nan)
    i = MIN_TRAIN
    while i < len(y):
        j = min(i + STEP, len(y))
        m = RF.fit_locked(Xm[:i], y[:i], lock or {}, names or RF.SIGNAL_FEATURES)
        p[i:j] = M.predict_proba(m, Xm[i:j])
        i = j
    return p


def calls(pu, pdn):
    k = np.where(pu + pdn > 0.98, 0.98 / (pu + pdn), 1.0)
    u, d = pu * k, pdn * k
    return np.array([RF.decide({"ลง": a, "นิ่ง": 1 - b - a, "ขึ้น": b}) if not np.isnan(b) else "" for a, b in zip(d, u)])


def side_metrics(yb, p, c, word, cls, mask):
    m = mask & ~np.isnan(p)
    return {"n": int(m.sum()), "pos": int(yb[m].sum()), "auc": F.auc(yb[m], p[m]) if 0 < yb[m].sum() < m.sum() else np.nan,
            "brier": float(np.mean((p[m] - yb[m]) ** 2)), "false": float(((p[m] >= RF.CALL_P) & (yb[m] == 0)).mean()),
            "caught": int(((c == word) & (cls == word) & m).sum()), "calls": int(((c == word) & m).sum())}


def fmt(s):
    return (f"AUC {s['auc']:.3f} | Brier {s['brier']:.4f} | ทายผิด {s['false']:.1%} | คำทาย {s['calls']:>2} ครั้ง จับได้ {s['caught']:>2}/{s['pos']}")


def judge(r, b):
    c1 = r["ทั้งช่วง"]["auc"] - b["ทั้งช่วง"]["auc"] >= 0.02 and all(r[n]["auc"] >= b[n]["auc"] for n in ("ครึ่งแรก", "ครึ่งหลัง"))
    c2 = r["ทั้งช่วง"]["brier"] <= b["ทั้งช่วง"]["brier"] and r["ปี 2026"]["brier"] <= b["ปี 2026"]["brier"]
    c3 = r["ทั้งช่วง"]["false"] - b["ทั้งช่วง"]["false"] <= FALSE_TOL
    c4 = r["ทั้งช่วง"]["caught"] > b["ทั้งช่วง"]["caught"]
    return c1 and c2 and c3 and c4, "".join("✓" if c else "✗" for c in (c1, c2, c3, c4))


def run(tables, eppo, fuel):
    d = dataset(tables, eppo, fuel)
    y, days = d.y.to_numpy(), pd.to_datetime(d.day)
    yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
    cls = np.where(yu == 1, "ขึ้น", np.where(yd == 1, "ลง", "นิ่ง"))
    Xb, Xa2 = np.vstack(d.x), np.vstack(d.a2x)
    E = np.column_stack([d.mm_dev, d.exref_d5])
    fund = d.fund.to_numpy()
    # ฝั่งลง : G95 = + ระดับกองทุน (แทนค่าที่หายด้วยมัธยฐาน) ; ล็อก fund_next
    if fuel in RF.DOWN_FUND_FUELS:
        fz = np.clip(np.where(np.isnan(fund), np.nanmedian(fund), fund), *RF.FUND_CLIP)
        Xd = np.column_stack([Xb, fz])
        names_d = RF.SIGNAL_FEATURES + ("fund",)
    else:
        Xd, names_d = Xb, RF.SIGNAL_FEATURES
    names_dE = tuple(names_d) + ("mm_dev", "exref_d5")
    up = {"BASE": wf(Xb, yu), "E": wf(np.column_stack([Xb, E]), yu)}
    if fuel == "G95":
        up["A2"] = wf(Xa2, yu)
        up["A2E"] = wf(np.column_stack([Xa2, E]), yu)
    dn = {"BASE": wf(Xd, yd, RF.DOWN_LOCK, names_d), "E": wf(np.column_stack([Xd, E]), yd, RF.DOWN_LOCK, names_dE)}
    ok = ~np.isnan(up["BASE"])
    idx = np.flatnonzero(ok)
    h = idx[len(idx) // 2]
    masks = {"ทั้งช่วง": ok, "ครึ่งแรก": ok & (np.arange(len(y)) < h), "ครึ่งหลัง": ok & (np.arange(len(y)) >= h),
             "ปี 2026": ok & (days.dt.year == 2026).to_numpy()}
    print(f"\n== {fuel} : {len(y)} คู่วัน ({days.min():%Y-%m-%d} ถึง {days.max():%Y-%m-%d}) ; ทดสอบ {int(ok.sum())} วัน ; "
          f"ขึ้นจริง {int(yu[ok].sum())} ลงจริง {int(yd[ok].sum())}")
    verdict = {}
    for side, word, probs, yb in (("ขึ้น", "ขึ้น", up, yu), ("ลง", "ลง", dn, yd)):
        res = {}
        for k, p in probs.items():
            c = calls(p, dn["BASE"]) if side == "ขึ้น" else calls(up["BASE"], p)
            res[k] = {n: side_metrics(yb, p, c, word, cls, m) for n, m in masks.items()}
        print(f"   ฝั่ง{side}")
        for n in masks:
            for k in probs:
                print(f"      [{n:<9}] {k:<4} {fmt(res[k][n])}")
        passed = {}
        for k in probs:
            if k == "BASE":
                continue
            ok_k, marks = judge(res[k], res["BASE"])
            print(f"      {k}: เกณฑ์ {marks} → {'ผ่าน' if ok_k else 'ไม่ผ่าน'}")
            if ok_k:
                passed[k] = res[k]["ทั้งช่วง"]["auc"]
        if not passed:
            verdict[side] = "คงเดิม"
        else:
            best = max(passed, key=passed.get)
            for k in ("E", "A2", "A2E"):
                if k in passed and passed[best] - passed[k] < 0.005:
                    best = k
                    break
            verdict[side] = f"ใช้ {best}"
    if fuel == "G95":
        print("   วันที่ปลีกขยับจริงตั้งแต่ ต.ค. 2026 (โอกาสฝั่งนั้น BASE / E ; mm_dev , exref_d5) :")
        for i in np.flatnonzero(ok & (days >= "2026-10-01").to_numpy() & (cls != "นิ่ง")):
            pr = (up if cls[i] == "ขึ้น" else dn)
            print(f"      {days[i] + pd.Timedelta(days=1):%d/%m} {y[i]:+.2f} : {pr['BASE'][i]:.0%} / {pr['E'][i]:.0%} ; mm_dev {d.mm_dev[i]:+.2f} , exref_d5 {d.exref_d5[i]:+.2f}")
    return verdict


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    a = ap.parse_args()
    _, tables = F.load(a.data_dir)
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    out = {fuel: run(tables, eppo, fuel) for fuel in ("B7", "G95")}
    print("\n== สรุป : " + " ; ".join(f"{f} ขึ้น {v['ขึ้น']} / ลง {v['ลง']}" for f, v in out.items()))


if __name__ == "__main__":
    main()
