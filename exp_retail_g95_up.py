"""
การทดลอง: สัญญาณ "MOPS ปิดแรง + ผู้ค้าประกาศขึ้น" ในโมเดลราคาปลีก G95 ฝั่งขึ้น

ที่มา (3/12/2026) : ปลีก G95 ขึ้น +0.75 (ปตท. 37.44 → 38.19 มีผล 3/12) แต่โมเดลสัญญาณให้โอกาสขึ้นเพียง 15% (โมเดล B) / 31% (รุ่นก่อน)
   คืนนั้น MOPS G95 ปิด +5.00 USD/bbl และ SFL ประกาศขึ้น G95 +0.05 ถึง +0.66 ; ตั้งแต่เริ่มบันทึก ปลีกขยับจริง 6 ครั้ง โมเดลจับไม่ได้เลย
   เจ้าของระบบสั่งให้เริ่ม (3/12/2026)

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูล : สัญญาณ = oil-bot/training_data + แท็บ Entry_* (retrain.merge_increment) ; EPPO = data/eppo_daily_long.csv + Entry_Eppo (ไม่นับ CARRIED)
  เป้าหมาย : ปลีก G95 วัน t+1 − วัน t >= 0.10 (ขึ้น) ; สัญญาณ ณ 20:30 ของวัน t
  เดิม (BASE) : โมเดลฝั่งขึ้นที่ใช้จริง = up_n, dn_n, close_last, fund_next
  ตัวแปรใหม่ (ณ 20:30) :
     rate_up  = เรทขึ้นสูงสุดของ G95 ที่ผู้ค้าประกาศและยังไม่มีผล (0 ถ้าไม่มี ; ตัดที่ 3) — exp_headsup_rate.hu_features
     push     = max(close_last, 0) × [มีผู้ค้าประกาศขึ้น (up_n > 0 หรือ rate_up > 0)]   ("MOPS ปิดแรง + ผู้ค้าประกาศขึ้น")
  ทางเลือก : A1 = BASE + rate_up ; A2 = BASE + rate_up + push
  การทดสอบ : walk-forward ขยายหน้าต่าง ฝึกขั้นต่ำ 150 คู่วัน ก้าว 30 ; ฝั่งลงไม่เปลี่ยน (ใช้ร่วมเพื่อนับคำทายแบบ decide())
  ผ่าน (ทุกข้อ) :
     1) AUC ฝั่งขึ้น เพิ่ม >= 0.02 ทั้งช่วง และไม่แย่ลงทั้งครึ่งแรกและครึ่งหลัง
     2) Brier ฝั่งขึ้น (ขึ้น/ไม่ขึ้น) ไม่แย่ลงทั้งช่วงและปี 2026
     3) ทาย "ขึ้น" ผิด (โอกาสขึ้น >= 0.35 แต่ไม่ขึ้นจริง) เพิ่มไม่เกิน 2 จุดของจำนวนวัน
     4) วันที่ปลีกขึ้นจริงที่คำทาย (decide) เป็น "ขึ้น" มากขึ้น
  ผ่านทั้งคู่ → AUC สูงกว่า (ห่าง < 0.005 เลือก A1 เพราะง่ายกว่า)
  ข้อควรระวัง : มีเรทในประกาศเพียงส่วนน้อยของข้อความ (exp_announced_min.py) ; วันที่ 3/12 ยังไม่อยู่ในข้อมูล (EPPO ยกมา) ;
     ทดสอบ 2 ทางเลือกจึงต้องผ่านทุกข้อพร้อมกัน

ผล (รัน 2026-12-03 ; สัญญาณ + EPPO ถึง 2/12/2026 ; 558 คู่วัน ทดสอบ 408 วัน ปลีกขึ้นจริง 33 วัน) : ไม่ผ่านทั้งสอง → คงเดิม
   ทั้งช่วง : AUC ขึ้น BASE 0.606 → A1 0.577 / A2 0.597 ✗ ; Brier 0.0751 → 0.0805 / 0.0784 ✗ ; ทายขึ้นผิด 2.7% → 3.2% / 2.9% ✓ ;
              จับวันขึ้นได้ 4 → 3 / 5
   ครึ่งแรก (2024–ต้น 2026) แย่ลงชัด (AUC 0.479 → 0.43) ; ครึ่งหลังและปี 2026 A2 ดีขึ้น (AUC 0.676 → 0.702 , Brier 0.0915 → 0.0834 ,
   ทายขึ้นผิด 5.9% → 3.7% , จับได้ 4 → 5) แต่เกณฑ์กำหนดให้ทั้งช่วงต้องดีขึ้น จึงไม่ผ่าน
   ข้อสังเกต : วันที่ปลีก G95 ขึ้นจริงปี 2026 หลายวัน MOPS ปิด "ลง" (เช่น 26/3 +6.00 ปิด −8.00 ; 12–19/10) = ขึ้นตามนโยบาย/กองทุน
     ไม่ใช่ตามต้นทุน → สัญญาณตลาดอย่างเดียวจับไม่ได้ ; ปีก่อน ๆ ไม่มีเรทในประกาศเลย ตัวแปรใหม่จึงมีผลเฉพาะช่วงหลัง
   ทดลองซ้ำ : เมื่อมีข้อมูลปี 2026 เพิ่ม (ช่วงที่ตัวแปรมีค่า) อีก 3–6 เดือน ; พิจารณาฝึกเฉพาะช่วงที่มีเรท (ตั้งเกณฑ์ใหม่ก่อนรัน)

ใช้: python exp_retail_g95_up.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_headsup_rate as X
import fit_model as F
import model as M
import retail_forecast as RF

warnings.filterwarnings("ignore")
MIN_TRAIN, STEP = 150, 30
FALSE_UP_TOL = 0.02
FUEL = "G95"


def dataset(tables, eppo):
    g = eppo[eppo.fuel == FUEL].drop_duplicates("day", keep="last").set_index("day").sort_index()
    rows = []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index:
            continue
        f = RF.signal_features(tables, FUEL, day)
        hu = X.hu_features(tables, pd.Timestamp(day) + pd.Timedelta(hours=RF.SIGNAL_HOUR), FUEL)
        x = RF.signal_vector(f)
        up_n, close = x[RF.SIGNAL_FEATURES.index("up_n")], x[RF.SIGNAL_FEATURES.index("close_last")]
        rate = float(hu["rate_up"])
        rows.append({"day": day, "y": float(g.retail[nxt] - r.retail), "x": x, "fund": float(r.fund) if pd.notna(r.fund) else np.nan,
                     "rate_up": rate, "push": max(float(close), 0.0) * float(up_n > 0 or rate > 0), "close": float(close)})
    return pd.DataFrame(rows)


def wf(Xm, y):
    p = np.full(len(y), np.nan)
    i = MIN_TRAIN
    while i < len(y):
        j = min(i + STEP, len(y))
        p[i:j] = M.predict_proba(M.fit_logistic(Xm[:i], y[:i]), Xm[i:j])
        i = j
    return p


def wf_down(Xb, fund, yd):
    """ฝั่งลงแบบที่ใช้จริง (down_fund ของ G95 + ล็อก fund_next) สำหรับนับคำทาย decide()"""
    p = np.full(len(yd), np.nan)
    i = MIN_TRAIN
    while i < len(yd):
        j = min(i + STEP, len(yd))
        ok = ~np.isnan(fund[:i])
        m = RF.fit_locked(np.column_stack([Xb[:i][ok], np.clip(fund[:i][ok], *RF.FUND_CLIP)]), yd[:i][ok], RF.DOWN_LOCK, RF.SIGNAL_FEATURES + ("fund",))
        fj = np.nan_to_num(fund[i:j], nan=float(np.nanmedian(fund[:i])))
        p[i:j] = M.predict_proba(m, np.column_stack([Xb[i:j], np.clip(fj, *RF.FUND_CLIP)]))
        i = j
    return p


def metrics(yu, cls, pu, pdn, mask):
    m = mask & ~np.isnan(pu)
    k = np.where(pu + pdn > 0.98, 0.98 / (pu + pdn), 1.0)
    u, d = pu * k, pdn * k
    calls = np.array([RF.decide({"ลง": a, "นิ่ง": 1 - b - a, "ขึ้น": b}) if mm else "" for a, b, mm in zip(d, u, m)])
    return {"n": int(m.sum()), "ups": int(yu[m].sum()), "auc": F.auc(yu[m], pu[m]) if 0 < yu[m].sum() < m.sum() else np.nan,
            "brier": float(np.mean((pu[m] - yu[m]) ** 2)), "false": float(((pu[m] >= RF.CALL_P) & (yu[m] == 0)).mean()),
            "caught": int(((calls == "ขึ้น") & (cls == "ขึ้น") & m).sum()), "up_calls": int(((calls == "ขึ้น") & m).sum())}


def fmt(s):
    return (f"n={s['n']:>3} ขึ้นจริง {s['ups']:>2} | AUC ขึ้น {s['auc']:.3f} | Brier {s['brier']:.4f} | ทายขึ้นผิด {s['false']:.1%} | "
            f"คำทาย 'ขึ้น' {s['up_calls']} ครั้ง จับวันขึ้นได้ {s['caught']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    a = ap.parse_args()
    _, tables = F.load(a.data_dir)
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    d = dataset(tables, eppo)
    y, days = d.y.to_numpy(), pd.to_datetime(d.day)
    yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
    cls = np.where(yu == 1, "ขึ้น", np.where(yd == 1, "ลง", "นิ่ง"))
    Xb = np.vstack(d.x)
    variants = {"BASE": Xb, "A1": np.column_stack([Xb, d.rate_up]), "A2": np.column_stack([Xb, d.rate_up, d.push])}
    pdn = wf_down(Xb, d.fund.to_numpy(), yd)
    probs = {k: wf(v, yu) for k, v in variants.items()}
    ok = ~np.isnan(probs["BASE"])
    idx = np.flatnonzero(ok)
    h = idx[len(idx) // 2]
    masks = {"ทั้งช่วง": ok, "ครึ่งแรก": ok & (np.arange(len(y)) < h), "ครึ่งหลัง": ok & (np.arange(len(y)) >= h),
             "ปี 2026": ok & (days.dt.year == 2026).to_numpy()}
    print(f"== G95 : {len(y)} คู่วัน ({days.min():%Y-%m-%d} ถึง {days.max():%Y-%m-%d}) ; ทดสอบ {int(ok.sum())} วัน ; "
          f"rate_up > 0 {int((d.rate_up > 0).sum())} วัน ; push > 0 {int((d.push > 0).sum())} วัน")
    res = {k: {n: metrics(yu, cls, p, pdn, m) for n, m in masks.items()} for k, p in probs.items()}
    for n in masks:
        print(f"   [{n}]")
        for k in variants:
            print(f"      {k:<4} {fmt(res[k][n])}")
    out = {}
    b = res["BASE"]
    for k in ("A1", "A2"):
        r = res[k]
        c1 = r["ทั้งช่วง"]["auc"] - b["ทั้งช่วง"]["auc"] >= 0.02 and all(r[n]["auc"] >= b[n]["auc"] for n in ("ครึ่งแรก", "ครึ่งหลัง"))
        c2 = r["ทั้งช่วง"]["brier"] <= b["ทั้งช่วง"]["brier"] and r["ปี 2026"]["brier"] <= b["ปี 2026"]["brier"]
        c3 = r["ทั้งช่วง"]["false"] - b["ทั้งช่วง"]["false"] <= FALSE_UP_TOL
        c4 = r["ทั้งช่วง"]["caught"] > b["ทั้งช่วง"]["caught"]
        out[k] = (c1 and c2 and c3 and c4, r["ทั้งช่วง"]["auc"])
        print(f"   {k}: เกณฑ์ 1 {'✓' if c1 else '✗'} 2 {'✓' if c2 else '✗'} 3 {'✓' if c3 else '✗'} 4 {'✓' if c4 else '✗'} → {'ผ่าน' if out[k][0] else 'ไม่ผ่าน'}")
    passed = {k: v for k, (p, v) in out.items() if p}
    choice = "ไม่ผ่าน → คงเดิม" if not passed else ("ใช้ A1" if "A1" in passed and max(passed.values()) - passed["A1"] < 0.005 else f"ใช้ {max(passed, key=passed.get)}")
    print(f"\n== สรุป : {choice}")
    print("   วันที่ปลีก G95 ขึ้นจริงในปี 2026 (โอกาสขึ้น BASE / A1 / A2 ; close_last , rate_up) :")
    for i in np.flatnonzero(masks["ปี 2026"] & (yu == 1)):
        print(f"      {days[i] + pd.Timedelta(days=1):%d/%m} {y[i]:+.2f} : {probs['BASE'][i]:.0%} / {probs['A1'][i]:.0%} / {probs['A2'][i]:.0%} "
              f"; close {d.close[i]:+.2f} , rate_up {d.rate_up[i]:.2f}")


if __name__ == "__main__":
    main()
