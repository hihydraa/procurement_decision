"""
การทดลอง: ระดับเงินกองทุน (ชดเชย − / เก็บเข้า +) ของแต่ละชนิด ในโมเดลราคาปลีก

ที่มา (3/12/2026) : เจ้าของระบบถามว่า "กองทุนที่เป็นตัวเลขชดเชย/สนับสนุน +/- ของแต่ละประเภท จะช่วยให้แม่นขึ้นหรือไม่"
   ดูทีละตัวแปร (ไม่ใช่ walk-forward ; ปี 2026) : ระดับกองทุน → ปลีกขึ้นวันถัดไป AUC ดีเซล 0.75 / G95 0.76 ;
   ก่อนวันที่ดีเซลขึ้น ชดเชยเฉลี่ย 8.82 บาท (วันอื่น 2.99) ; ปี 2024–25 G95 0.56–0.59 (ดีเซลขยับน้อยเกินวัด)
   โมเดลที่ใช้ : ฝั่งขึ้นทั้งสองชนิดและฝั่งลงดีเซลไม่มีระดับกองทุน (มีเฉพาะ fund_next = การเปลี่ยนที่มีผลพรุ่งนี้) ; ฝั่งลง G95 มีแล้ว
   เจ้าของระบบสั่งให้เริ่ม (3/12/2026)

เทมเพลต (ตั้งก่อนรัน 2026-12-03)
  ข้อมูล : เหมือน exp_retail_mm.py (สัญญาณ + EPPO ถึง 2/12/2026) ; ประกาศฉบับ 203 ใช้วันที่มีผลที่แก้แล้ว (2026-12-03)
  ตัวแปร (ตัด ±30 บาท/ลิตร) :
     F1 = ระดับกองทุนในไฟล์ EPPO ของวัน t (รู้ก่อน 20:30 ในวันทำการ)
     F2 = ระดับกองทุนที่มีผลพรุ่งนี้ ≈ F1 + fund_next (ประกาศ กบน. คืนนี้ ; ไม่มีประกาศ = เท่าเดิม)
  ใส่ที่ : ฝั่งขึ้นของ ดีเซล และ G95 ; ฝั่งลงของดีเซล (ฝั่งลง G95 มีระดับกองทุนอยู่แล้ว ไม่ทดสอบ)
  การทดสอบ : walk-forward ขยายหน้าต่าง ฝึกขั้นต่ำ 150 คู่วัน ก้าว 30 ; decide() ใช้ฝั่งที่ไม่ได้ทดสอบจาก BASE
  ผ่าน (ต่อชนิด ต่อฝั่ง ทุกข้อ ; เทียบ BASE) — เหมือน exp_retail_mm.py :
     1) AUC เพิ่ม >= 0.02 ทั้งช่วง และไม่แย่ลงทั้งครึ่งแรกและครึ่งหลัง
     2) Brier ไม่แย่ลงทั้งช่วงและปี 2026
     3) ทายผิดเพิ่มไม่เกิน 2 จุด
     4) วันที่ขยับจริงที่ decide() ทายถูก มากขึ้น
  ผ่านทั้งคู่ → AUC สูงกว่า (ห่าง < 0.005 เลือก F2 เพราะใช้ได้ทุกวันรวมเสาร์–อาทิตย์)
  ข้อควรระวัง : ดีเซลได้แรงจากวิกฤต มี.ค.–เม.ย. 2026 (ชดเชยถึง 27 บาท) ; ดีเซลปี 2024–25 ขยับน้อยมาก ครึ่งแรกอาจวัด AUC ไม่ได้
     (ถ้าวัดไม่ได้ ข้อ 1 ใช้เฉพาะครึ่งที่วัดได้) ; ตัวแปรเลือกจากการดูทั้งชุดก่อน จึงมองดีเกินจริงได้

ผล (รัน 2026-12-03 ; ดีเซล 407 / G95 408 วันทดสอบ) : ไม่ผ่านทุกชนิด → คงเดิม
   G95 ฝั่งขึ้น (F1 ≈ F2) : ทั้งช่วง AUC 0.606 → 0.639 ✓(+0.033) ; Brier 0.0751 → 0.0718 ✓ ; ทายขึ้นผิด 2.7% → 1.7% ✓ ; จับได้ 4 → 5 ✓
       แต่ครึ่งแรก (2024–ต้น 2026) AUC 0.479 → 0.465 ลดเล็กน้อย → เกณฑ์ 1 ✗
       ครึ่งหลัง/ปี 2026 ดีขึ้นชัด : AUC 0.676 → 0.751 , Brier 0.0915 → 0.0820 , ทายขึ้นผิด 5.9% → 3.7%
       วันที่ G95 ขึ้นจริง ต.ค. 2026 (ชดเชย ~4–5 บาท) : โอกาสขึ้น 4–35% → 10–52%
   ดีเซล ขึ้น/ลง : AUC ไม่เพิ่ม (0.884 → 0.864 ; 0.807 → 0.798) แม้ Brier ดีขึ้นเล็กน้อย ; ไม่มีคำทายขึ้นทั้งสองแบบ
       → ระดับกองทุนดีเซลบอกได้ดีเมื่อดูทีละตัวแปร แต่ไม่เพิ่มอะไรเมื่อมีสัญญาณผู้ค้า/MOPS อยู่แล้ว (ข้อมูลซ้ำกัน)
   F1 (ไฟล์ EPPO) กับ F2 (ประกาศ กบน. คืนนี้) ให้ผลแทบเท่ากัน

ใช้: python exp_retail_fund_level.py <data_dir สัญญาณที่รวมแล้ว> <eppo_long.csv ที่รวมแล้ว>
"""
import argparse
import warnings

import numpy as np
import pandas as pd

import exp_retail_mm as XM
import fit_model as F
import retail_forecast as RF

warnings.filterwarnings("ignore")
CLIP = (-30.0, 30.0)


def dataset(tables, eppo, fuel):
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    i_fn = RF.SIGNAL_FEATURES.index("fund_next")
    rows = []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index:
            continue
        x = RF.signal_vector(RF.signal_features(tables, fuel, day))
        f1 = float(r.fund) if pd.notna(r.fund) else np.nan
        rows.append({"day": day, "y": float(g.retail[nxt] - r.retail), "x": x, "fund": f1,
                     "f1": f1, "f2": f1 + float(x[i_fn]) if pd.notna(r.fund) else np.nan})
    d = pd.DataFrame(rows)
    for c in ("f1", "f2"):
        d[c] = d[c].fillna(d[c].median()).clip(*CLIP)
    return d


def judge(r, b):
    halves = [n for n in ("ครึ่งแรก", "ครึ่งหลัง") if not (np.isnan(r[n]["auc"]) or np.isnan(b[n]["auc"]))]
    c1 = r["ทั้งช่วง"]["auc"] - b["ทั้งช่วง"]["auc"] >= 0.02 and all(r[n]["auc"] >= b[n]["auc"] for n in halves)
    c2 = r["ทั้งช่วง"]["brier"] <= b["ทั้งช่วง"]["brier"] and r["ปี 2026"]["brier"] <= b["ปี 2026"]["brier"]
    c3 = r["ทั้งช่วง"]["false"] - b["ทั้งช่วง"]["false"] <= XM.FALSE_TOL
    c4 = r["ทั้งช่วง"]["caught"] > b["ทั้งช่วง"]["caught"]
    return c1 and c2 and c3 and c4, "".join("✓" if c else "✗" for c in (c1, c2, c3, c4))


def run(tables, eppo, fuel):
    d = dataset(tables, eppo, fuel)
    y, days = d.y.to_numpy(), pd.to_datetime(d.day)
    yu, yd = (y >= RF.MOVE).astype(float), (y <= -RF.MOVE).astype(float)
    cls = np.where(yu == 1, "ขึ้น", np.where(yd == 1, "ลง", "นิ่ง"))
    Xb = np.vstack(d.x)
    if fuel in RF.DOWN_FUND_FUELS:
        fz = np.clip(np.where(np.isnan(d.fund), np.nanmedian(d.fund), d.fund), *RF.FUND_CLIP)
        Xd, names_d = np.column_stack([Xb, fz]), RF.SIGNAL_FEATURES + ("fund",)
    else:
        Xd, names_d = Xb, RF.SIGNAL_FEATURES
    up = {"BASE": XM.wf(Xb, yu), "F1": XM.wf(np.column_stack([Xb, d.f1]), yu), "F2": XM.wf(np.column_stack([Xb, d.f2]), yu)}
    dn = {"BASE": XM.wf(Xd, yd, RF.DOWN_LOCK, names_d)}
    if fuel not in RF.DOWN_FUND_FUELS:
        for k in ("F1", "F2"):
            dn[k] = XM.wf(np.column_stack([Xd, d[k.lower()]]), yd, RF.DOWN_LOCK, tuple(names_d) + ("lvl",))
    ok = ~np.isnan(up["BASE"])
    idx = np.flatnonzero(ok)
    h = idx[len(idx) // 2]
    masks = {"ทั้งช่วง": ok, "ครึ่งแรก": ok & (np.arange(len(y)) < h), "ครึ่งหลัง": ok & (np.arange(len(y)) >= h),
             "ปี 2026": ok & (days.dt.year == 2026).to_numpy()}
    print(f"\n== {fuel} : {len(y)} คู่วัน ({days.min():%Y-%m-%d} ถึง {days.max():%Y-%m-%d}) ; ทดสอบ {int(ok.sum())} วัน ; "
          f"ขึ้นจริง {int(yu[ok].sum())} ลงจริง {int(yd[ok].sum())} ; ระดับกองทุน {d.f1.min():+.2f} ถึง {d.f1.max():+.2f}")
    verdict = {}
    for side, probs, yb in (("ขึ้น", up, yu), ("ลง", dn, yd)):
        if len(probs) == 1:
            verdict[side] = "ไม่ทดสอบ (มีระดับกองทุนแล้ว)"
            continue
        res = {}
        for k, p in probs.items():
            c = XM.calls(p, dn["BASE"]) if side == "ขึ้น" else XM.calls(up["BASE"], p)
            res[k] = {n: XM.side_metrics(yb, p, c, side, cls, m) for n, m in masks.items()}
        print(f"   ฝั่ง{side}")
        for n in masks:
            for k in probs:
                print(f"      [{n:<9}] {k:<4} {XM.fmt(res[k][n])}")
        passed = {}
        for k in ("F1", "F2"):
            ok_k, marks = judge(res[k], res["BASE"])
            print(f"      {k}: เกณฑ์ {marks} → {'ผ่าน' if ok_k else 'ไม่ผ่าน'}")
            if ok_k:
                passed[k] = res[k]["ทั้งช่วง"]["auc"]
        if not passed:
            verdict[side] = "คงเดิม"
        else:
            best = "F2" if "F2" in passed and max(passed.values()) - passed["F2"] < 0.005 else max(passed, key=passed.get)
            verdict[side] = f"ใช้ {best}"
    print("   วันที่ปลีกขยับจริงตั้งแต่ ต.ค. 2026 (โอกาสฝั่งนั้น BASE / F1 / F2 ; ระดับกองทุน F1 → F2) :")
    for i in np.flatnonzero(ok & (days >= "2026-10-01").to_numpy() & (cls != "นิ่ง")):
        pr = up if cls[i] == "ขึ้น" else dn
        if "F1" not in pr:
            continue
        print(f"      {days[i] + pd.Timedelta(days=1):%d/%m} {y[i]:+.2f} : {pr['BASE'][i]:.0%} / {pr['F1'][i]:.0%} / {pr['F2'][i]:.0%} ; "
              f"{d.f1[i]:+.2f} → {d.f2[i]:+.2f}")
    return verdict


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data_dir")
    ap.add_argument("eppo")
    a = ap.parse_args()
    _, tables = F.load(a.data_dir)
    fund = tables.fund
    fix = fund.issue_no.astype(str).str.split(".").str[0].eq("203") & fund.effective_date.astype(str).str.startswith("2026-11-03")
    fund.loc[fix, "effective_date"] = "2026-12-03"                          # ประกาศพิมพ์เดือนผิด (แก้ในชีทแล้ว 3/12/2026)
    eppo = pd.read_csv(a.eppo, parse_dates=["day"])
    out = {fuel: run(tables, eppo, fuel) for fuel in ("B7", "G95")}
    print("\n== สรุป : " + " ; ".join(f"{f} ขึ้น {v['ขึ้น']} / ลง {v['ลง']}" for f, v in out.items()))


if __name__ == "__main__":
    main()
