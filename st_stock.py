"""
บัญชีสต็อกรายวันของ ST (ยางตลาด) แยกชนิด : ถัง + รถมิเตอร์ รวมเป็นก้อนเดียวต่อชนิด (การย้ายถัง->รถไม่เปลี่ยนสต็อกรวม)

สมการ (ต่อวัน d ต่อชนิด) : เปิดวัน(d+1) = เปิดวัน(d) + ซื้อเข้าที่ถึงใน d - ขาย POS ใน d - ดีเซลใช้ภายใน(d)
ย้อนกลับจากจุดอ้างอิง (config/st/st_stock_snapshots.csv = สต็อกเปิดวัน 4 ธ.ค. 69 หลังรถ MT เติมเต็ม ก่อนขายของวัน)
  ซื้อเข้า  = data/po_trips.csv เฉพาะ dest=ยางตลาด, counts_as_purchase, ไม่ใช่ลิตรที่ยังไม่ระบุปลายทาง ; B7 -> DIESEL ; เลื่อนตาม arrival_lag_days
  ขาย       = data/st_sales_daily.csv ทุกช่องทางรวมกัน
  ดีเซลใช้ภายใน = ค่าประมาณคงที่ (config/st/st_assumptions.csv) เพราะซื้อมากกว่าขายต่อเนื่อง ~1,000-1,600 ลิตร/วัน : ดีเซลจึงมีช่วง low/high
ข้อจำกัด : ต่อเนื่องได้เฉพาะ ledger_start (PO ส.ค. ยังอ่านไม่ได้) ; ค่าประมาณคลาดเคลื่อนสะสมย้อนไกลๆ ; ดู within_bounds ทุกครั้ง

ใช้: python st_stock.py [--out data/st_stock_daily.csv]
"""
import argparse
import csv

import pandas as pd

FUELS = ["DIESEL", "B20", "G91", "G95"]
THAI_FUEL = {"ดีเซล": "DIESEL", "B20": "B20", "G91": "G91", "G95": "G95"}
PO_FUEL = {"B7": "DIESEL", "B20": "B20", "G91": "G91", "G95": "G95"}          # E20 ไม่ขายที่ ST
OUT_FIELDS = ["date", "fuel", "opening_est", "opening_low", "opening_high", "arrivals_l", "sales_l", "internal_use_l",
              "cover_days_est", "within_bounds"]


def load_assumptions(path):
    a = {"internal": {}, "ub": {}, "tank": {}, "event": None}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            k, fu, v = r["key"], r["fuel"], r["value"]
            if k == "internal_use_l_per_day":
                a["internal"][fu] = float(v)
            elif k == "soft_upper_bound_l":
                a["ub"][fu] = float(v)
            elif k == "tank_capacity_l":
                a["tank"][fu] = float(v)
            elif k == "event_period":
                a["event"] = tuple(pd.Timestamp(x) for x in v.split(".."))
            else:
                try:
                    a[k] = int(v)
                except ValueError:
                    try:
                        a[k] = float(v)
                    except ValueError:
                        a[k] = v
    return a


def load_anchor(path):
    """(วันที่, {ชนิด: ลิตรรวมถัง+รถ}) จากไฟล์ snapshot ; ต้องมีวันที่เดียว"""
    s = pd.read_csv(path)
    assert s.snapshot_date.nunique() == 1, "ไฟล์ snapshot ต้องมีวันที่เดียวต่อไฟล์ (ตอนนี้)"
    s["f"] = s.fuel.map(THAI_FUEL)
    return pd.Timestamp(s.snapshot_date.iloc[0]), s.groupby("f").liters.sum().to_dict()


def st_arrivals(po: pd.DataFrame, lag_days: int) -> pd.DataFrame:
    """ลิตรที่ถึง ST ต่อวันต่อชนิด จาก PO (เลื่อนวันตาม lag) ; ไม่นับ ไม่มีซื้อ / ยังไม่ระบุปลายทาง / ปลายทางอื่น"""
    p = po[(po.dest == "ยางตลาด") & po.counts_as_purchase.astype(bool) & ~po.unallocated.astype(bool)].copy()
    p["f"] = p.fuel.map(PO_FUEL)
    p = p.dropna(subset=["f"])
    p["arr"] = pd.to_datetime(p["date"]) + pd.Timedelta(days=lag_days)
    return p.groupby(["arr", "f"]).dest_l.sum().unstack().reindex(columns=FUELS).fillna(0)


def build_ledger(sales: pd.DataFrame, po: pd.DataFrame, anchor_date, anchor: dict, a: dict, start=None) -> pd.DataFrame:
    """สต็อกเปิดวัน (กลาง/ต่ำ/สูง) ของทุกวันตั้งแต่ start ถึงวันอ้างอิง (รวมวันอ้างอิง) ต่อชนิด"""
    start = pd.Timestamp(start or a["ledger_start"])
    days = pd.date_range(start, anchor_date - pd.Timedelta(days=1))
    arr = st_arrivals(po, a["arrival_lag_days"]).reindex(days).fillna(0)
    sal = sales.assign(date=pd.to_datetime(sales["date"])).groupby(["date", "fuel"]).liters.sum().unstack().reindex(index=days, columns=FUELS).fillna(0)
    rows = []
    for f in FUELS:
        r = {"est": a["internal"].get("DIESEL_mid", 0.0) if f == "DIESEL" else 0.0,
             "low": a["internal"].get("DIESEL_low", 0.0) if f == "DIESEL" else 0.0,
             "high": a["internal"].get("DIESEL_high", 0.0) if f == "DIESEL" else 0.0}
        cur = {k: anchor.get(f, 0.0) for k in r}
        rows.append((f, anchor_date, dict(cur), r))
        for d in reversed(days):
            # เปิด(d) = เปิด(d+1) - ซื้อเข้า(d) + ขาย(d) + ใช้ภายใน(d) ; ใช้ภายในมาก -> ในอดีตต้องมีสต็อกมากกว่า
            for k in cur:
                cur[k] = cur[k] - arr[f][d] + sal[f][d] + r[k]
            rows.append((f, d, dict(cur), r))
    out = []
    for f, d, cur, r in rows:
        in_days = d in days
        out.append({"date": d, "fuel": f, "opening_est": cur["est"], "opening_low": min(cur["low"], cur["high"]),
                    "opening_high": max(cur["low"], cur["high"]),
                    "arrivals_l": float(arr[f][d]) if in_days else None, "sales_l": float(sal[f][d]) if in_days else None,
                    "internal_use_l": r["est"] if in_days else None})
    df = pd.DataFrame(out).sort_values(["fuel", "date"]).reset_index(drop=True)
    return finish(df, a)


def finish(df, a):
    avg14 = df.groupby("fuel").sales_l.transform(lambda x: x.shift(1).rolling(14, min_periods=7).mean())
    df["cover_days_est"] = (df.opening_est / (avg14 + (df.fuel == "DIESEL") * a["internal"].get("DIESEL_mid", 0.0))).round(2)
    df["within_bounds"] = (df.opening_est >= 0) & (df.opening_est <= df.fuel.map(a["ub"]))
    for c in ("opening_est", "opening_low", "opening_high"):
        df[c] = df[c].round(0)
    return df


def extend_forward(df, sales, po, anchor_date, anchor, a):
    """ต่อสต็อกไปข้างหน้าหลังวันอ้างอิง : เปิด(d+1) = เปิด(d) + ซื้อเข้า(d) - ขาย(d) - ใช้ภายใน(d)
    ไปจนถึงวันถัดจากวันขายล่าสุด ; ถ้าไม่มีข้อมูลขายตั้งแต่วันอ้างอิงจะคืน df เดิม"""
    s = sales.assign(date=pd.to_datetime(sales["date"]))
    last = s.date.max()
    if last < anchor_date:
        return df
    days = pd.date_range(anchor_date, last)
    arr = st_arrivals(po, a["arrival_lag_days"]).reindex(days).fillna(0)
    sal = s.groupby(["date", "fuel"]).liters.sum().unstack().reindex(index=days, columns=FUELS).fillna(0)
    df = df.copy()
    rows = []
    for f in FUELS:
        v = float(anchor.get(f, 0.0))
        cur = {"est": v, "low": v, "high": v}
        iu = {"est": a["internal"].get("DIESEL_mid", 0.0), "low": a["internal"].get("DIESEL_low", 0.0),
              "high": a["internal"].get("DIESEL_high", 0.0)} if f == "DIESEL" else {"est": 0.0, "low": 0.0, "high": 0.0}
        for d in list(days) + [last + pd.Timedelta(days=1)]:
            fill = dict(arrivals_l=float(arr[f][d]) if d in days else None, sales_l=float(sal[f][d]) if d in days else None,
                        internal_use_l=iu["est"] if d in days else None)
            if d == anchor_date:                       # แถววันอ้างอิงมีอยู่แล้ว : เติมซื้อ/ขายของวันนั้น
                m = (df.fuel == f) & (df.date == anchor_date)
                for k, x in fill.items():
                    df.loc[m, k] = x
            else:
                rows.append({"date": d, "fuel": f, "opening_est": cur["est"], "opening_low": min(cur["low"], cur["high"]),
                             "opening_high": max(cur["low"], cur["high"]), **fill})
            if d in days:
                for k in cur:
                    cur[k] += arr[f][d] - sal[f][d] - iu[k]
    return pd.concat([df, pd.DataFrame(rows)], ignore_index=True).sort_values(["fuel", "date"]).reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/st_stock_daily.csv")
    ap.add_argument("--po", default="data/po_trips.csv")
    ap.add_argument("--sales", default="data/st_sales_daily.csv")
    ap.add_argument("--anchor", default="config/st/st_stock_snapshots.csv")
    ap.add_argument("--assumptions", default="config/st/st_assumptions.csv")
    x = ap.parse_args()
    a = load_assumptions(x.assumptions)
    d0, anchor = load_anchor(x.anchor)
    sales, po = pd.read_csv(x.sales), pd.read_csv(x.po)
    df = build_ledger(sales, po, d0, anchor, a)
    df = finish(extend_forward(df, sales, po, d0, anchor, a), a)
    df[OUT_FIELDS].to_csv(x.out, index=False, encoding="utf-8")
    print(f"[STOCK] เขียน {x.out}: {len(df)} แถว ช่วง {df.date.min():%Y-%m-%d} .. {df.date.max():%Y-%m-%d} (วันอ้างอิง {d0:%Y-%m-%d} = สต็อกจริง)")
    for f in FUELS:
        g = df[df.fuel == f]
        bad = int((~g.within_bounds).sum())
        print(f"[STOCK] {f}: ประมาณ min {g.opening_est.min():,.0f} / max {g.opening_est.max():,.0f} ; ช่วง low-high ณ วันเริ่ม "
              f"{g.opening_low.iloc[0]:,.0f}-{g.opening_high.iloc[0]:,.0f} ; วันนอกเกณฑ์สมเหตุสมผล {bad}/{len(g)}")


if __name__ == "__main__":
    main()
