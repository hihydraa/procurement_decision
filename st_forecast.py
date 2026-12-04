"""
พยากรณ์ยอดขายรายวันของ ST แยกชนิด (DIESEL, B20, G91, G95) จาก POS จริง (data/st_sales_daily.csv)

โมเดล (เลือกด้วย backtest ย้อนหลัง ไม่ใช่เดา) :
  naive4  = ค่าเฉลี่ยวันเดียวกันของสัปดาห์ย้อนหลัง 4 สัปดาห์
  lvl14   = เหมือน lvl_dow แต่ระดับเฉลี่ยแค่ 14 วันหลัง
  lvl_dow = ระดับ (เฉลี่ย 28 วันหลัง ปรับตามวัน) x ตัวคูณวันในสัปดาห์ (จาก 8 สัปดาห์หลัง)
  ensemble = เฉลี่ยสองตัวบน
ช่วงเหตุการณ์พิเศษ (config/st/st_assumptions.csv event_period, ม.ค. ผู้ใช้ยืนยันเป็น outlier) ถูกตัดออกจากข้อมูลสอน
ช่วงความไม่แน่นอน p10/p90 = quantile ของสัดส่วนจริง/พยากรณ์ใน backtest (แยกตามชนิด ตามวันอาทิตย์/วันอื่น)
ข้อจำกัด : ยังไม่รู้วันหยุดนักขัตฤกษ์/เหตุการณ์ราคา ; วันอาทิตย์ขายต่ำมาก (~5% ของวันปกติ)

ใช้: python st_forecast.py [--horizon 14]
"""
import argparse
import numpy as np
import pandas as pd
from st_stock import FUELS, load_assumptions

MODELS = ["naive4", "lvl_dow", "lvl14", "ensemble"]


def daily_matrix(sales: pd.DataFrame) -> pd.DataFrame:
    d = sales.assign(date=pd.to_datetime(sales["date"])).groupby(["date", "fuel"]).liters.sum().unstack()
    d = d.reindex(columns=FUELS).fillna(0.0)
    return d.reindex(pd.date_range(d.index.min(), d.index.max()), fill_value=np.nan)


def mask_event(d: pd.DataFrame, event):
    if event:
        d = d.copy()
        d.loc[event[0]:event[1]] = np.nan
    return d


def predict(hist: pd.Series, target, model: str) -> float:
    """พยากรณ์วัน target จากข้อมูลก่อนหน้า (hist index = วันที่, NaN = ตัดทิ้ง) ; ใช้เฉพาะ hist.index < target"""
    h = hist[hist.index < target].dropna()
    dow = target.dayofweek
    same = h[h.index.dayofweek == dow].iloc[-4:]
    n4 = same.mean() if len(same) else np.nan
    w = h.iloc[-56:]
    if len(w) >= 14:
        fac = w.groupby(w.index.dayofweek).mean() / w.mean()
        lvl = (h.iloc[-28:] / h.iloc[-28:].index.dayofweek.map(fac).values).mean()
        ld = lvl * fac.get(dow, np.nan)
        l14 = (h.iloc[-14:] / h.iloc[-14:].index.dayofweek.map(fac).values).mean() * fac.get(dow, np.nan)
    else:
        ld = l14 = np.nan
    if model == "naive4":
        return n4
    if model == "lvl_dow":
        return ld
    if model == "lvl14":
        return l14   # ระดับ 14 วัน : ตามแนวโน้มที่เปลี่ยนเร็ว (เช่น B20 ที่ยอดโตหลายเท่า)
    return np.nanmean([n4, ld]) if not (np.isnan(n4) and np.isnan(ld)) else np.nan


def backtest(d: pd.DataFrame, start, end, horizon_days=(1,)) -> pd.DataFrame:
    rows = []
    for f in FUELS:
        for t in pd.date_range(start, end):
            if pd.isna(d[f].get(t)):
                continue
            for h in horizon_days:
                hist = d[f][d.index <= t - pd.Timedelta(days=h)]
                for m in MODELS:
                    rows.append(dict(date=t, fuel=f, horizon=h, model=m, actual=d[f][t], pred=predict(hist, t, m)))
    return pd.DataFrame(rows)


def score(bt: pd.DataFrame) -> pd.DataFrame:
    b = bt.dropna(subset=["pred"]).copy()
    b["sun"] = b.date.dt.dayofweek == 6
    b["ae"] = (b.pred - b.actual).abs()
    g = b.groupby(["fuel", "model", "horizon"])
    out = g.apply(lambda x: pd.Series({
        "wape_pct": 100 * x.ae.sum() / x.actual.sum(),
        "wape_mon_sat_pct": 100 * x[~x.sun].ae.sum() / x[~x.sun].actual.sum(),
        "bias_pct": 100 * (x.pred - x.actual).sum() / x.actual.sum(),
        "n": len(x)}), include_groups=False).round(2).reset_index()
    return out


def forecast(d: pd.DataFrame, bt: pd.DataFrame, best: dict, horizon: int) -> pd.DataFrame:
    last = d.dropna(how="all").index.max()
    rows = []
    for f in FUELS:
        b = bt[(bt.fuel == f) & (bt.model == best[f]) & (bt.horizon == 1)].dropna(subset=["pred"])
        b = b[b.actual > 0]
        r_sun = (b.actual / b.pred)[b.date.dt.dayofweek == 6]
        r_oth = (b.actual / b.pred)[b.date.dt.dayofweek != 6]
        q = lambda r, p: float(np.quantile(r, p)) if len(r) >= 8 else float("nan")
        for k in range(1, horizon + 1):
            t = last + pd.Timedelta(days=k)
            p = predict(d[f], t, best[f])
            r = r_sun if t.dayofweek == 6 else r_oth
            rows.append(dict(date=t.date(), fuel=f, model=best[f], forecast_l=round(p),
                             p10_l=round(p * q(r, 0.10)), p90_l=round(p * q(r, 0.90))))
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sales", default="data/st_sales_daily.csv")
    ap.add_argument("--assumptions", default="config/st/st_assumptions.csv")
    ap.add_argument("--horizon", type=int, default=14)
    ap.add_argument("--bt-start", default="2026-07-01")
    ap.add_argument("--out", default="data/st_forecast_daily.csv")
    ap.add_argument("--out-bt", default="data/st_forecast_backtest.csv")
    x = ap.parse_args()
    a = load_assumptions(x.assumptions)
    d = mask_event(daily_matrix(pd.read_csv(x.sales)), a["event"])
    last = d.dropna(how="all").index.max()
    bt = backtest(d, x.bt_start, last, horizon_days=(1, 3, 7))
    sc = score(bt)
    best = {f: sc[(sc.fuel == f) & (sc.horizon == 1)].sort_values("wape_pct").model.iloc[0] for f in FUELS}
    fc = forecast(d, bt, best, x.horizon)
    sc.to_csv("data/st_forecast_scores.csv", index=False)
    bt.assign(actual=bt.actual.round(0), pred=bt.pred.round(0)).to_csv(x.out_bt, index=False)
    fc.to_csv(x.out, index=False)
    print(sc[sc.horizon == 1].to_string(index=False))
    print("best:", best)
    print(fc.pivot(index="date", columns="fuel", values="forecast_l").to_string())


if __name__ == "__main__":
    main()
