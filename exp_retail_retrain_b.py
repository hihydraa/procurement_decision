"""
ทดสอบทางเลือก B: ฝึกโมเดลราคาปลีกใหม่ด้วยข้อมูลถึงปัจจุบัน และล็อกทิศน้ำหนัก fund_next ในโมเดลฝั่ง "ลง" ให้ไม่เป็นบวก

ที่มา (30/11/2026) : เจ้าของระบบเลือก B "และเก็บผลเพื่อวิเคราะห์ด้วย เพื่อดูประสิทธิภาพโมเดล"
   โมเดลที่ใช้อยู่ฝึกถึง 20/10/2026 ; ฝึกใหม่ถึง 24/11 แบบไม่ล็อกแล้วน้ำหนัก fund_next ฝั่งลงของดีเซลกลับทิศ −0.06 → +0.39

เทมเพลต (ตั้งก่อนรัน 2026-11-30)
  ข้อมูล : สัญญาณ = oil-bot/training_data + แท็บ Entry_* (retrain.merge_increment) ; EPPO = data/eppo_daily_long.csv + Entry_Eppo (ไม่นับ CARRIED)
  เป้าหมาย : ปลีก EPPO วัน t+1 − วัน t ; ขึ้น/ลง = ขยับ >= 0.10 ; คำทายจาก decide() เหมือนของจริง
  ตัวเลือก : CUR = retail_signal_model.json ที่ใช้อยู่ (ค่าคงที่ ; ก่อน 21/10 เป็นข้อมูลที่ใช้ฝึก) ;
             U = ฝึกใหม่ไม่ล็อก ; B = ฝึกใหม่ล็อก fund_next ฝั่งลง (fit_locked)
  การทดสอบ : walk-forward ขยายหน้าต่าง ฝึกขั้นต่ำ 150 คู่วัน ก้าว 30 (U , B) ; CUR ใช้ค่าคงที่
  ช่วงที่รายงาน : ทั้งช่วง walk-forward , ปี 2026 , นอกตัวอย่างของ CUR (21/10/2026 ขึ้นไป)
  เกณฑ์ใช้ B แทน CUR (ทุกข้อ ต่อชนิดน้ำมัน) :
     1) ช่วง 21/10 ขึ้นไป : คำทายถูกของ B >= CUR และทายผิดทิศไม่เพิ่ม
     2) ปี 2026 (walk-forward) : Brier 3 กลุ่มของ B ไม่แย่กว่า U เกิน 0.005 (ราคาของการล็อก)
  ข้อควรระวัง : ช่วง 21/10 ขึ้นไปมีเพียง ~27 วัน ตัวเลขแกว่งได้มาก ; จึงบันทึกคำทายของ CUR คู่ขนานต่อไปใน RetailFcLog

ผล (รัน 2026-11-30 ; สัญญาณ + EPPO ถึง 27/11/2026 ; 555/556 คู่วัน ; walk-forward 405/406 วัน) : ผ่านทั้งสองชนิด → ใช้ B
   ดีเซล 21/10 ขึ้นไป (21 วัน) : ถูก CUR 16 / B 16 ; ผิดทิศ 0 / 0 ; Brier 0.342 → 0.255 ;
         วันที่ปลีกลดจริง 29/10, 6/11, 11/11, 18/11, 25/11 : โอกาสลง CUR 10–23% → B 15–32% (ยังต่ำกว่าเกณฑ์ทาย "ลง" 35%)
         ปี 2026 Brier B − U = +0.0007 (การล็อกแทบไม่เสียอะไร) ; ล็อกทำงาน (fund_next ฝั่งลง U = บวก → B = 0)
   G95 21/10 ขึ้นไป : ถูก 15 / 15 ; ผิดทิศ 0 / 0 ; Brier 0.451 → 0.451 ; การล็อกไม่ทำงาน (น้ำหนักทิศถูกอยู่แล้ว B = U)
         26/11 (ลดจริง −0.70) : โอกาสลง CUR 32% → B 22% (แย่ลง) ; 3/11–4/11 (ไม่ปรับ) B ให้โอกาสลงสูงขึ้น 22–35%
   ข้อสังเกต : ทั้งช่วงก่อน 21/10 CUR ดูดีกว่าเพราะเป็นข้อมูลที่ใช้ฝึก CUR เอง (เทียบไม่ได้) ; 21 วันยังน้อย จึงบันทึก CUR คู่ขนาน
     (RetailFcLog คอลัมน์ prev_* ; ไฟล์ retail_signal_model_prev.json) เพื่อเทียบต่อด้วยผลจริง
   โมเดลสุดท้าย (ฝึกถึง 26/11) : ดีเซลฝั่งลง w = [0.09, 0.35, −1.33, 0.00 (ล็อก)] เดิม [0.16, 0.37, −0.93, −0.06]

ใช้: python exp_retail_retrain_b.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว>
"""
import argparse
import json
import warnings

import numpy as np
import pandas as pd

import fit_model as F
import model as M
import retail_forecast as RF

warnings.filterwarnings("ignore")
MIN_TRAIN, STEP = 150, 30
OOS_FROM = pd.Timestamp("2026-10-21")


def dataset(tables, eppo, fuel):
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    rows = []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index:
            continue
        rows.append({"day": day, "y": float(g.retail[nxt] - r.retail), "x": RF.signal_vector(RF.signal_features(tables, fuel, day)),
                     "fund": float(r.fund) if pd.notna(r.fund) else np.nan})
    return pd.DataFrame(rows)


def probs(m, X, fund, fuel):
    pu = M.predict_proba(m["up"], X)
    pdn = M.predict_proba(m["down"], X)
    if m.get("down_fund") is not None:
        ok = ~np.isnan(fund)
        pdn = pdn.copy()
        pdn[ok] = M.predict_proba(m["down_fund"], np.column_stack([X[ok], np.clip(fund[ok], *RF.FUND_CLIP)]))
    k = np.where(pu + pdn > 0.98, 0.98 / (pu + pdn), 1.0)
    return pu * k, pdn * k


def fit(X, y, fund, fuel, lock):
    yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
    dl = RF.DOWN_LOCK if lock else {}
    m = {"up": M.fit_logistic(X, yu), "down": RF.fit_locked(X, yd, dl)}
    ok = ~np.isnan(fund)
    if fuel in RF.DOWN_FUND_FUELS and ok.sum() >= 100 and 0 < yd[ok].sum() < ok.sum():
        m["down_fund"] = RF.fit_locked(np.column_stack([X[ok], np.clip(fund[ok], *RF.FUND_CLIP)]), yd[ok], dl, RF.SIGNAL_FEATURES + ("fund",))
    return m


def wf(X, y, fund, fuel, lock):
    pu, pdn = np.full(len(y), np.nan), np.full(len(y), np.nan)
    i = MIN_TRAIN
    while i < len(y):
        j = min(i + STEP, len(y))
        m = fit(X[:i], y[:i], fund[:i], fuel, lock)
        pu[i:j], pdn[i:j] = probs(m, X[i:j], fund[i:j], fuel)
        i = j
    return pu, pdn


def calls(pu, pdn):
    return np.array([RF.decide({"ลง": d, "นิ่ง": 1 - u - d, "ขึ้น": u}) if not np.isnan(u) else "" for u, d in zip(pu, pdn)])


def score(y, pu, pdn, mask):
    m = mask & ~np.isnan(pu)
    cls = np.where(y >= RF.MOVE, "ขึ้น", np.where(y <= -RF.MOVE, "ลง", "นิ่ง"))
    c = calls(pu, pdn)
    oh = np.column_stack([cls == "ลง", cls == "นิ่ง", cls == "ขึ้น"]).astype(float)
    P = np.column_stack([pdn, 1 - pu - pdn, pu])
    dirn = m & np.isin(c, ("ขึ้น", "ลง"))
    return {"n": int(m.sum()), "brier": float(np.mean(np.sum((P[m] - oh[m]) ** 2, axis=1))) if m.any() else np.nan,
            "auc_up": F.auc((cls[m] == "ขึ้น").astype(float), pu[m]) if 0 < (cls[m] == "ขึ้น").sum() < m.sum() else np.nan,
            "auc_dn": F.auc((cls[m] == "ลง").astype(float), pdn[m]) if 0 < (cls[m] == "ลง").sum() < m.sum() else np.nan,
            "right": int((m & (c == cls)).sum()), "known": int((m & (c != "ไม่ชัด")).sum()),
            "dir_calls": int(dirn.sum()), "dir_right": int((dirn & (c == cls)).sum()),
            "wrong_dir": int((dirn & (c != cls) & (cls != "นิ่ง")).sum()),
            "moves": int((m & (cls != "นิ่ง")).sum()), "moves_caught": int((m & (cls != "นิ่ง") & (c == cls)).sum())}


def fmt(s):
    return (f"n={s['n']:>3} Brier {s['brier']:.4f} AUC ขึ้น {s['auc_up']:.3f} ลง {s['auc_dn']:.3f} | ถูก {s['right']}/{s['known']} (ไม่นับไม่ชัด) ; "
            f"ฟันธงขึ้น/ลง {s['dir_calls']} ถูก {s['dir_right']} ผิดทิศ {s['wrong_dir']} ; วันที่ขยับจริง {s['moves']} จับได้ {s['moves_caught']}")


def run(tables, eppo, fuel, cur):
    d = dataset(tables, eppo, fuel)
    X, y, fund = np.vstack(d.x), d.y.to_numpy(), d.fund.to_numpy()
    days = pd.to_datetime(d.day)
    res = {"CUR": probs(cur[fuel], X, fund, fuel), "U": wf(X, y, fund, fuel, False), "B": wf(X, y, fund, fuel, True)}
    ok = ~np.isnan(res["U"][0])
    masks = {"ทั้งช่วง (wf)": ok, "ปี 2026": ok & (days.dt.year == 2026).to_numpy(), "21/10 ขึ้นไป": ok & (days >= OOS_FROM).to_numpy()}
    print(f"\n== {fuel} : {len(y)} คู่วัน ({days.min():%Y-%m-%d} ถึง {days.max():%Y-%m-%d})")
    sc = {}
    for name, mk in masks.items():
        print(f"   [{name}]")
        for v, (pu, pdn) in res.items():
            sc[(name, v)] = score(y, pu, pdn, mk)
            print(f"      {v:<3} {fmt(sc[(name, v)])}")
    o_b, o_c = sc[("21/10 ขึ้นไป", "B")], sc[("21/10 ขึ้นไป", "CUR")]
    c1 = o_b["right"] >= o_c["right"] and o_b["wrong_dir"] <= o_c["wrong_dir"]
    c2 = sc[("ปี 2026", "B")]["brier"] - sc[("ปี 2026", "U")]["brier"] <= 0.005
    print(f"   เกณฑ์ 1 {'✓' if c1 else '✗'}  เกณฑ์ 2 {'✓' if c2 else '✗'}  → {'ใช้ B' if c1 and c2 else 'คง CUR'}")
    print("   รายวันตั้งแต่ 21/10 (วันเป้าหมาย : ปลีกจริง | CUR / B คำทาย (ลง/ขึ้น %))")
    cc, cb = calls(*res["CUR"]), calls(*res["B"])
    for i in np.flatnonzero(masks["21/10 ขึ้นไป"]):
        print(f"      {days[i] + pd.Timedelta(days=1):%d/%m} {y[i]:+.2f} | CUR {cc[i]:<6} ({res['CUR'][1][i]:.0%}/{res['CUR'][0][i]:.0%}) "
              f"| B {cb[i]:<6} ({res['B'][1][i]:.0%}/{res['B'][0][i]:.0%})")
    return c1 and c2


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    a = ap.parse_args()
    _, tables = F.load(a.data_dir)
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    with open(RF.SIGNAL_MODEL_FILE, encoding="utf-8") as fh:
        cur = json.load(fh)
    out = {fuel: run(tables, eppo, fuel, cur) for fuel in ("B7", "G95")}
    print("\n== สรุป : " + " ; ".join(f"{k} {'ใช้ B' if v else 'คง CUR'}" for k, v in out.items()))


if __name__ == "__main__":
    main()
