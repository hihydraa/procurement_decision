"""รวมข้อมูลรายวันของ ST (ซื้อ/ขาย/พยากรณ์/สต็อก/ราคา) เป็นไฟล์เดียวสำหรับ dashboard : data/st_dashboard_daily.csv
หนึ่งแถว = วัน x ชนิดน้ำมัน (DIESEL, B20, G91, G95) ; วันอนาคตมีเฉพาะ forecast_l
สต็อก B20 ไม่ใส่ (ย้อนคำนวณแล้วไม่สมเหตุสมผล ดู st_stock.py) ; ประหยัด = (ราคาประกาศ - ราคาจ่าย) x ลิตร เฉพาะแถวที่ PO มีราคาประกาศ
ใช้: python dashboard_data.py
"""
import pandas as pd
from st_stock import FUELS, PO_FUEL

OUT = ["date", "fuel", "sales_l", "forecast_l", "bought_l", "ticket_l", "avg_price", "list_price_cover_l", "saving_baht",
       "opening_stock_l", "cover_days", "stock_ok"]


def build(po, sales, stock, fc, bt):
    p = po[(po.dest == "ยางตลาด") & po.counts_as_purchase.astype(bool) & ~po.unallocated.astype(bool)].copy()
    p["f"] = p.fuel.map(PO_FUEL)
    p = p.dropna(subset=["f"])
    p["amt"] = p.price * p.dest_l
    p["has_list"] = p.list_price.notna()
    p["save"] = ((p.list_price - p.price) * p.dest_l).where(p.has_list, 0.0)
    p["lcov"] = p.dest_l.where(p.has_list, 0.0)
    p["tick"] = p.dest_l.where(p.source_kind.astype(str).str.contains("ตั๋ว"), 0.0)
    g = p.groupby(["date", "f"]).agg(bought_l=("dest_l", "sum"), ticket_l=("tick", "sum"), amt=("amt", "sum"),
                                      saving_baht=("save", "sum"), list_price_cover_l=("lcov", "sum")).reset_index()
    g["avg_price"] = (g.amt / g.bought_l).round(3)
    g = g.rename(columns={"f": "fuel"}).drop(columns="amt")
    s = sales.groupby(["date", "fuel"]).liters.sum().rename("sales_l").reset_index()
    b = bt[(bt.horizon == 1)]
    best = b.groupby("fuel").apply(lambda x: x.groupby("model").apply(lambda y: (y.pred - y.actual).abs().sum() / y.actual.sum()).idxmin(), include_groups=False)
    b = b[b.model == b.fuel.map(best)][["date", "fuel", "pred"]].rename(columns={"pred": "forecast_l"})
    f = pd.concat([b, fc[["date", "fuel", "forecast_l"]]]).drop_duplicates(["date", "fuel"], keep="last")
    st = stock[["date", "fuel", "opening_est", "cover_days_est", "within_bounds"]].rename(
        columns={"opening_est": "opening_stock_l", "cover_days_est": "cover_days", "within_bounds": "stock_ok"})
    st.loc[st.fuel == "B20", ["opening_stock_l", "cover_days"]] = None
    grid = pd.MultiIndex.from_product([sorted(set(st.date) | set(f.date) | set(s.date)), FUELS], names=["date", "fuel"]).to_frame(index=False)
    d = grid
    for x in (s, g, f, st):
        d = d.merge(x, on=["date", "fuel"], how="left")
    d = d[d.date >= "2026-09-01"]
    for c in ("bought_l", "ticket_l", "saving_baht", "list_price_cover_l"):
        d[c] = d[c].fillna(0).where(d.date <= "2026-12-03", None)
    d["saving_baht"] = d.saving_baht.round(0)
    d["forecast_l"] = d.forecast_l.round(0)
    return d[OUT].sort_values(["date", "fuel"])


if __name__ == "__main__":
    r = lambda p, **k: pd.read_csv(p, **k)
    d = build(r("data/po_trips.csv"), r("data/st_sales_daily.csv"), r("data/st_stock_daily.csv"),
              r("data/st_forecast_daily.csv"), r("data/st_forecast_backtest.csv"))
    d.to_csv("data/st_dashboard_daily.csv", index=False, encoding="utf-8")
    print(len(d), d.date.min(), d.date.max())
    print(d[d.date >= "2026-11-30"].to_string(index=False))
