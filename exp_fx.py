"""
การทดลอง: อัตราแลกเปลี่ยน USD/THB ในโมเดลแนวโน้มราคาหน้าคลัง (24 ชม. / รายช่วงเวลา) และโมเดลราคาปลีก

ที่มา (3/12/2026) : เจ้าของระบบถามว่า "ถ้าคำนึงถึงเรื่อง currency จะแม่นขึ้นหรือไม่" (ส่งไฟล์ USD/THB ปี 2026)
   ดูทีละตัวแปรปี 2026 (~153 วัน) : ค่าเงินรายวัน → ปลีกขยับ AUC 0.55–0.62 (ทิศกลับด้านทฤษฎี) ; ค่าเงิน 5 วัน 0.52–0.64 ;
   ค่าเงิน 5 วันสัมพันธ์กับต้นทุนหน้าโรงกลั่นวันถัดไป +0.20–0.25 ; ค่าเงินขยับ ±0.44%/วัน ≈ 0.10–0.14 บาท/ลิตร
   (ต้นทุนหน้าโรงกลั่นขยับเฉลี่ย 0.5–0.8 บาท/วัน) ; เจ้าของระบบสั่งให้เริ่ม (3/12/2026)

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูลค่าเงิน : Twelve Data USD/THB รายวัน 30/11/2023–1/1/2026 + ไฟล์ของเจ้าของระบบ (Investing.com) 1/1–3/12/2026
     ใช้ราคาปิดของ "วันก่อนหน้า" (ราคาปิดรายวันออกหลังเที่ยงคืนเวลาไทย จึงไม่ใช้ของวันเดียวกัน)
     fx_r1 = % เปลี่ยนของราคาปิดล่าสุดเทียบก่อนหน้า ; fx_r5 = % เปลี่ยน 5 ราคาปิด ; close_thb = close_last × ค่าเงิน / 158.987 (บาท/ลิตร)
  ส่วน A — แนวโน้มราคาหน้าคลัง (6 key ของ exp_headsup_rate.KEYS ; walk-forward เดิม) :
     O1 = เดิม + close_thb (MOPS ปิดล่าสุดเป็นบาท/ลิตร) ; O2 = เดิม + fx_r5
     ผ่าน = AUC เฉลี่ย (ขึ้น/ลง) +0.01 และไม่แย่ลงทั้งสองครึ่ง ; ฟันธงถูกไม่ลด ผิดทิศเพิ่มไม่เกิน 1 จุด
  ส่วน B — ราคาปลีก (ดีเซล/G95 ฝั่งขึ้นและลง ; exp_retail_mm.py) : R1 = เดิม + fx_r5 ; R2 = เดิม + fx_r1 + fx_r5
     ผ่าน = เกณฑ์ 4 ข้อเดียวกับ exp_retail_mm.judge (AUC +0.02 , Brier ไม่แย่ลงทั้งช่วงและปี 2026 , ทายผิด +≤2 จุด , จับได้มากขึ้น)
  ข้อควรระวัง : คาดว่าผลเล็ก ; ทดสอบหลายตัว จึงต้องผ่านทุกข้อพร้อมกัน

ผล (รัน 2026-12-03 ; ค่าเงิน 849 วัน 30/11/2023–3/12/2026) : ไม่ผ่านทุกส่วน → คงเดิม (ไฟล์ค่าเงินไม่ได้เก็บใน repo)
   ส่วน A : AUC แทบไม่ขยับทุก key (เช่น B7_H24 0.801 → O1 0.802 / O2 0.801 ; G95_H24 0.781 → 0.781 / 0.778) ; ฟันธงถูก/ผิดทิศเท่าเดิม
     → ราคาของผู้ค้าเป็นเงินบาทที่รวมผลค่าเงินแล้ว และค่าเงินขยับน้อยเทียบ MOPS ; แปลง MOPS เป็นบาทไม่เพิ่มข้อมูล
   ส่วน B : ไม่ผ่านทุกชนิดทุกฝั่ง ; ดีที่สุด G95 ขึ้น R2 AUC 0.606 → 0.628 แต่ Brier แย่ลงและจับได้น้อยลง (4 → 3)
     G95 ลง R1 ปี 2026 ดีขึ้นเล็กน้อย (AUC 0.657 → 0.667 , จับได้ 2 → 3) แต่ทั้งช่วง AUC ลด (0.637 → 0.601)

ใช้: python exp_fx.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว> <fx_twelvedata.txt> <fx_investing.csv>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_headsup_rate as X
import exp_retail_mm as XM
import fit_model as F
import model as M
import retail_forecast as RF
import signals as S

warnings.filterwarnings("ignore")
L_PER_BBL = 158.987


def load_fx(td_path, inv_path) -> pd.Series:
    td = pd.read_csv(td_path, sep=" ", names=["day", "close"], parse_dates=["day"])
    inv = pd.read_csv(inv_path)
    inv = pd.DataFrame({"day": pd.to_datetime(inv.Date, format="%m/%d/%Y"), "close": pd.to_numeric(inv.Price)})
    s = pd.concat([td[td.day < inv.day.min()], inv]).drop_duplicates("day", keep="last").set_index("day").close.sort_index()
    return s


def fx_feats(fx: pd.Series, day) -> dict:
    """ราคาปิดก่อนวัน day (ไม่รวมวัน day)"""
    w = fx[fx.index < pd.Timestamp(day).normalize()]
    if len(w) < 6:
        return {"fx": np.nan, "fx_r1": 0.0, "fx_r5": 0.0}
    return {"fx": float(w.iloc[-1]), "fx_r1": float(np.clip(100 * (w.iloc[-1] / w.iloc[-2] - 1), -3, 3)),
            "fx_r5": float(np.clip(100 * (w.iloc[-1] / w.iloc[-6] - 1), -5, 5))}


def part_a(book, tables, fx):
    print("\n######## ส่วน A : แนวโน้มราคาหน้าคลัง")
    out = []
    for key, fuel, hz, kind in X.KEYS:
        df = F.build_outlook_dataset(book, tables, fuel, hz, M.OUTLOOK_REF_HOUR, v2=(kind != "v1s"))
        ff = pd.DataFrame([fx_feats(fx, d) for d in df.date])
        y = df.y.to_numpy()
        X0 = X.base_matrix(df, kind)
        close = X0[:, M.FEATURES.index("close_last")]
        fxv = ff.fx.fillna(ff.fx.median()).to_numpy()
        h24 = hz == 24
        allm = np.ones(len(y), bool)
        c0, pr0, pf0 = X.wf(X0, y, h24)
        a0, s0 = X.auc3(y, pr0, pf0), X.stats(y, c0, allm)
        print(f"\n== {key} : {len(y)} วัน ; เดิม AUC {a0[0]:.3f} (ครึ่ง {a0[1]:.3f}/{a0[2]:.3f}) ; {X.fmt(s0)}")
        res = {"key": key, "base": a0[0], "pass": {}}
        for var, extra in (("O1", close * fxv / L_PER_BBL), ("O2", ff.fx_r5.to_numpy())):
            c1, pr1, pf1 = X.wf(np.column_stack([X0, extra]), y, h24)
            a1, s1 = X.auc3(y, pr1, pf1), X.stats(y, c1, allm)
            ok1 = a1[0] - a0[0] >= 0.01 and a1[1] >= a0[1] and a1[2] >= a0[2]
            ok2 = (not s1["n"] or not s0["n"]) or (s1["right"] >= s0["right"] and s1["wrong"] <= s0["wrong"] + 0.01)
            res["pass"][var] = (ok1 and ok2, a1[0])
            print(f"   {var}: AUC {a1[0]:.3f} (ครึ่ง {a1[1]:.3f}/{a1[2]:.3f}) [{'✓' if ok1 else '✗'}] ; {X.fmt(s1)} [{'✓' if ok2 else '✗'}]"
                  f" → {'ผ่าน' if ok1 and ok2 else 'ไม่ผ่าน'}")
        out.append(res)
    return out


def part_b(tables, eppo, fx):
    print("\n######## ส่วน B : ราคาปลีก")
    verdict = {}
    for fuel in ("B7", "G95"):
        d = XM.dataset(tables, eppo, fuel)
        ff = pd.DataFrame([fx_feats(fx, day + pd.Timedelta(days=1)) for day in pd.to_datetime(d.day)])   # ราคาปิดถึงวัน t (ก่อนวัน t+1)
        y, days = d.y.to_numpy(), pd.to_datetime(d.day)
        yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
        cls = np.where(yu == 1, "ขึ้น", np.where(yd == 1, "ลง", "นิ่ง"))
        Xb = np.vstack(d.x)
        if fuel in RF.DOWN_FUND_FUELS:
            fz = np.clip(np.where(np.isnan(d.fund), np.nanmedian(d.fund), d.fund), *RF.FUND_CLIP)
            Xd, names_d = np.column_stack([Xb, fz]), RF.SIGNAL_FEATURES + ("fund",)
        else:
            Xd, names_d = Xb, RF.SIGNAL_FEATURES
        R = {"R1": ff[["fx_r5"]].to_numpy(), "R2": ff[["fx_r1", "fx_r5"]].to_numpy()}
        up = {"BASE": XM.wf(Xb, yu), **{k: XM.wf(np.column_stack([Xb, v]), yu) for k, v in R.items()}}
        dn = {"BASE": XM.wf(Xd, yd, RF.DOWN_LOCK, names_d),
              **{k: XM.wf(np.column_stack([Xd, v]), yd, RF.DOWN_LOCK, tuple(names_d) + tuple(f"fx{i}" for i in range(v.shape[1]))) for k, v in R.items()}}
        ok = ~np.isnan(up["BASE"])
        idx = np.flatnonzero(ok)
        h = idx[len(idx) // 2]
        masks = {"ทั้งช่วง": ok, "ครึ่งแรก": ok & (np.arange(len(y)) < h), "ครึ่งหลัง": ok & (np.arange(len(y)) >= h),
                 "ปี 2026": ok & (days.dt.year == 2026).to_numpy()}
        print(f"\n== {fuel} : ทดสอบ {int(ok.sum())} วัน ; ขึ้นจริง {int(yu[ok].sum())} ลงจริง {int(yd[ok].sum())}")
        for side, probs, yb in (("ขึ้น", up, yu), ("ลง", dn, yd)):
            res = {}
            for k, p in probs.items():
                c = XM.calls(p, dn["BASE"]) if side == "ขึ้น" else XM.calls(up["BASE"], p)
                res[k] = {n: XM.side_metrics(yb, p, c, side, cls, m) for n, m in masks.items()}
            print(f"   ฝั่ง{side}")
            for n in ("ทั้งช่วง", "ปี 2026"):
                for k in probs:
                    print(f"      [{n:<8}] {k:<4} {XM.fmt(res[k][n])}")
            passed = []
            for k in R:
                halves = [n for n in ("ครึ่งแรก", "ครึ่งหลัง") if not (np.isnan(res[k][n]["auc"]) or np.isnan(res["BASE"][n]["auc"]))]
                b, r = res["BASE"], res[k]
                c1 = r["ทั้งช่วง"]["auc"] - b["ทั้งช่วง"]["auc"] >= 0.02 and all(r[n]["auc"] >= b[n]["auc"] for n in halves)
                c2 = r["ทั้งช่วง"]["brier"] <= b["ทั้งช่วง"]["brier"] and r["ปี 2026"]["brier"] <= b["ปี 2026"]["brier"]
                c3 = r["ทั้งช่วง"]["false"] - b["ทั้งช่วง"]["false"] <= XM.FALSE_TOL
                c4 = r["ทั้งช่วง"]["caught"] > b["ทั้งช่วง"]["caught"]
                print(f"      {k}: เกณฑ์ {''.join('✓' if c else '✗' for c in (c1, c2, c3, c4))} → {'ผ่าน' if c1 and c2 and c3 and c4 else 'ไม่ผ่าน'}")
                if c1 and c2 and c3 and c4:
                    passed.append(k)
            verdict[(fuel, side)] = passed[0] if passed else "คงเดิม"
    return verdict


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    ap.add_argument("fx_td")
    ap.add_argument("fx_inv")
    a = ap.parse_args()
    fx = load_fx(a.fx_td, a.fx_inv)
    print(f"ค่าเงิน {fx.index.min():%Y-%m-%d} ถึง {fx.index.max():%Y-%m-%d} ({len(fx)} วัน)")
    prices, tables = F.load(a.data_dir)
    fx203 = tables.fund.issue_no.astype(str).str.split(".").str[0].eq("203")
    tables.fund.loc[fx203, "effective_date"] = pd.Timestamp("2026-12-03")
    book = S.PriceBook(prices)
    ra = part_a(book, tables, fx)
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    rb = part_b(tables, eppo, fx)
    print("\n== สรุป ส่วน A : " + " ; ".join(f"{r['key']} " + ("/".join(v for v, (ok, _) in r["pass"].items() if ok) or "คงเดิม") for r in ra))
    print("== สรุป ส่วน B : " + " ; ".join(f"{f} {s} {v}" for (f, s), v in rb.items()))


if __name__ == "__main__":
    main()
