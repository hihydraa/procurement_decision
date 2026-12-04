"""
ราคาของแต่ละคลังรายวัน (ราคา ณ สิ้นวัน ต่อ jobber x ผู้ให้บริการ x คลัง x ชนิด) จากแท็บ PriceLog ของชีท OIL BOT -> data/depot_daily_close.csv
ใช้เป็นฐานเทียบ "ฝีมือซื้อ" : ราคาที่ jobber ของสาขาประกาศ ณ คลังที่สาขาซื้อได้จริง + ค่าขนส่งของคลังนั้น (ไม่ใช่ราคาต่ำสุดทั้งตลาดที่อาจมาจาก jobber/คลังที่สาขาซื้อไม่ได้)
ราคา ณ สิ้นวัน = ประกาศล่าสุดที่มีผลก่อน 24:00 ของวันนั้น (ราคาอยู่ต่อไปจนกว่าจะมีประกาศใหม่) ; ประกาศที่เก่ากว่า STALE_DAYS วัน หรือเก่ากว่าประกาศล่าสุดของ jobber เดียวกันเกิน PEER_DAYS วัน ไม่ใช้
ใช้: python export_depot_prices.py   (ต้องมี SA_EMAIL / SA_PRIVATE_KEY ; อ่านอย่างเดียว)
"""
import csv

import pandas as pd

from depot_transport import canon_depot

FUEL_MAP = {"B7": "DIESEL", "G91": "G91", "G95": "G95"}
OUT_FIELDS = ["date", "fuel", "jobber", "provider", "warehouse", "depot_key", "price", "effective"]
START = "2026-09-01"
STALE_DAYS = 14
PEER_DAYS = 3          # ราคาของคลังต้องประกาศไม่เก่ากว่าประกาศล่าสุดของ jobber เดียวกัน/ชนิดเดียวกันเกินกี่วัน (คลังที่เงียบไปนานมักไม่ได้ขายแล้ว ราคาเก่าซื้อไม่ได้จริง)
KEYS = ["jobber", "provider", "warehouse", "fuel"]


def drop_peer_stale(df, peer_days=PEER_DAYS):
    """ตัดแถวที่ประกาศเก่ากว่าประกาศล่าสุดของ (วัน, jobber, ชนิด) เกิน peer_days วัน"""
    if df.empty:
        return df
    eff = pd.to_datetime(df["effective"])
    latest = eff.groupby([df["date"], df["jobber"], df["fuel"]]).transform("max")
    return df[(latest - eff) <= pd.Timedelta(days=peer_days)].reset_index(drop=True)


def daily_depot_close(df, start=START, stale_days=STALE_DAYS):
    """df = build_frame(...) (คอลัมน์ jobber, provider, warehouse, fuel, price, effective) -> DataFrame OUT_FIELDS (หนึ่งแถว = วัน x คีย์)"""
    d = df.copy()
    d["fuel"] = d["fuel"].map(FUEL_MAP)
    d = d.dropna(subset=["fuel", "price", "effective"])
    d = d[(d.jobber.astype(str).str.strip() != "") & (d.warehouse.astype(str).str.strip() != "")]
    if d.empty:
        return pd.DataFrame(columns=OUT_FIELDS)
    d = d.assign(effective=pd.to_datetime(d["effective"])).sort_values("effective", kind="stable")
    days = pd.date_range(max(pd.Timestamp(start), d.effective.min().normalize()), d.effective.max().normalize(), freq="D")
    keys = d[KEYS].drop_duplicates()
    grid = keys.merge(pd.DataFrame({"day": days}), how="cross")
    grid["t"] = grid["day"] + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
    m = pd.merge_asof(grid.sort_values("t"), d[KEYS + ["price", "effective"]], left_on="t", right_on="effective", by=KEYS, direction="backward")
    m = m.dropna(subset=["price"])
    m = m[(m.t - m.effective) <= pd.Timedelta(days=stale_days)]
    m["date"] = m["day"].dt.date.astype(str)
    m["depot_key"] = [canon_depot(f"{p} {w}") for p, w in zip(m.provider, m.warehouse)]
    m["price"] = m["price"].round(3)
    m["effective"] = m["effective"].dt.strftime("%Y-%m-%d %H:%M")
    out = m.sort_values(["date", "fuel", "jobber", "depot_key"])[OUT_FIELDS].reset_index(drop=True)
    return drop_peer_stale(out)


def main(out="data/depot_daily_close.csv"):
    from common import OILBOT_SHEET_ID, get_token, sheets_get
    from pricelog_frame import build_frame
    df = build_frame(sheets_get(get_token(), OILBOT_SHEET_ID, "PriceLog!A1:Q200000"))
    res = daily_depot_close(df)
    res.to_csv(out, index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    print(f"[DEPOTPX] PriceLog {len(df)} แถว -> {len(res)} แถวรายวัน ; {res.date.min() if len(res) else '-'} .. {res.date.max() if len(res) else '-'} ; "
          f"jobber {sorted(res.jobber.unique()) if len(res) else []}")


if __name__ == "__main__":
    main()
