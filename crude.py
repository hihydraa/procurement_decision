"""
เงาโมเดลแนวโน้ม 48 ชม. + น้ำมันดิบ (WTI/Brent) — เจ้าของระบบสั่ง 3/12/2026 : บันทึกคู่ขนานใน OutlookLog (crude_*) ไม่แสดงในไลน์

ที่มา : exp_crude_intraday.py / exp_crude2.py — น้ำมันดิบมีผลต่อราคา Jobber ราว 2 วัน (ส่งผ่าน MOPS) ;
   ทดสอบย้อนหลัง 48 ชม. "เดิม + น้ำมันดิบทั้งหมด" : ดีเซล AUC 0.705 ฟันธงถูก 62% ผิดทิศ 20% (เดิม 0.707 / 61% / 21%) ;
   G95 AUC 0.686 ถูก 60% ผิดทิศ 22% (เดิม 0.672 / 60% / 23%) — ยังไม่ผ่านเกณฑ์ จึงเก็บผลจริงเดินหน้าก่อน
เกณฑ์ใช้จริง (ตั้งไว้ล่วงหน้า 3/12/2026 ; วัดจาก OutlookLog แถว 48 ชม. รอบ 20:30 ที่มีผลจริง ตั้งแต่ 4/12/2026) — เมื่อครบ 40 วันที่มีผล :
   ต่อชนิด : ฟันธงถูก (ขยับ >= 10 สต. ตามทิศ) ของ crude_tier มากกว่าของ tier เดิมอย่างน้อย 3 จุด และผิดทิศไม่มากกว่า
   → ผ่านแล้วเสนอเจ้าของระบบ (ห้ามเปลี่ยนเอง)
หมายเหตุ (ตรวจ 3/12/2026) : โมเดล 48 ชม. ที่ใช้จริงเป็นชุดตัวแปร v1 (ย้อนหลัง AUC ดีเซล 0.683 ถูก 59% ผิดทิศ 23% ; G95 0.664 / 61% / 25%)
   ส่วนเงาใช้ชุดของการทดลอง (ดีเซล v1s , G95 v2) + น้ำมันดิบ ตามตารางที่เจ้าของระบบเลือก — จึงต่างจากโมเดลที่ใช้ทั้งชุดตัวแปรและน้ำมันดิบ

ตัวแปร (ณ จุดอ้างอิง 20:30 ของวัน d ; ตรงกับการทดลอง) :
   after_w / after_b = % เปลี่ยนราคาปิดแท่ง 1 ชม. ที่เริ่ม 19:00 เทียบแท่งที่เริ่ม 14:00 (เวลาไทย) ของวัน d (ไม่มี = 0 ; ตัด ±10)
   w_r1 , w_r2 , w_r5 , b_r1 , b_r2 = % เปลี่ยนของราคาปิดรายวัน (วันซื้อขายสหรัฐ <= d−1) 1 , 2 , 5 วัน (ไม่มี = 0)
แหล่ง : Yahoo Finance (CL=F , BZ=F) ทั้งตอนฝึกและตอนใช้ ; ดึงไม่ได้ = ไม่บันทึกเงา (ไม่กระทบคำทายหลัก)
"""
import json
import os

import numpy as np
import pandas as pd

MODEL_FILE = "crude_shadow_model.json"
SYMBOLS = {"w": "CL=F", "b": "BZ=F"}
FEATURES = ("after_w", "after_b", "w_r1", "w_r2", "w_r5", "b_r1", "b_r2")
KEYS = {"B7": ("B7_H48", "v1s"), "G95": ("G95_H48", "v2")}
FROM_BAR, TO_BAR = 14, 19
_CACHE = {}


def parse_chart(js: dict, daily: bool) -> pd.Series:
    """คำตอบ chart API ของ Yahoo → ราคาปิด ; รายชั่วโมง index = เวลาเริ่มแท่ง (เวลาไทย) ; รายวัน index = วันซื้อขายสหรัฐ"""
    r = js["chart"]["result"][0]
    ts = pd.to_datetime(r["timestamp"], unit="s", utc=True)
    ts = ts.tz_convert("America/New_York").normalize().tz_localize(None) if daily else ts.tz_convert("Asia/Bangkok").tz_localize(None)
    s = pd.Series(r["indicators"]["quote"][0]["close"], index=ts, dtype=float).dropna()
    return s[~s.index.duplicated(keep="last")].sort_index()


def fetch(symbol: str, rng: str, interval: str) -> pd.Series:
    import requests
    r = requests.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}", params={"range": rng, "interval": interval},
                     headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
    r.raise_for_status()
    return parse_chart(r.json(), interval == "1d")


def after_move(hourly: pd.Series, day) -> float:
    d = pd.Timestamp(day).normalize()
    g = hourly[(hourly.index >= d) & (hourly.index < d + pd.Timedelta(days=1))]
    a, b = g[g.index.hour <= FROM_BAR], g[(g.index.hour <= TO_BAR) & (g.index.hour > FROM_BAR)]
    if not len(a) or not len(b):
        return 0.0
    return float(np.clip(100 * (b.iloc[-1] / a.iloc[-1] - 1), -10, 10))


def daily_changes(daily: pd.Series, day, lags=(1, 2, 5)) -> list:
    """ราคาปิดวันซื้อขายสหรัฐ <= day−1 (รู้แล้วตอนเช้าวัน day เวลาไทย) ; ล่าสุดเก่าเกิน 5 วัน = 0"""
    d = pd.Timestamp(day).normalize()
    s = daily[daily.index <= d - pd.Timedelta(days=1)]
    if len(s) <= max(lags) or (d - s.index[-1]).days > 6:
        return [0.0] * len(lags)
    clip = {1: 10, 2: 15, 5: 25}
    return [float(np.clip(100 * (s.iloc[-1] / s.iloc[-1 - k] - 1), -clip[k], clip[k])) for k in lags]


def features(day, hourly: dict, daily: dict) -> np.ndarray:
    return np.array([after_move(hourly["w"], day), after_move(hourly["b"], day), *daily_changes(daily["w"], day),
                     *daily_changes(daily["b"], day, (1, 2))])


def live_features(day) -> np.ndarray | None:
    """ตัวแปร ณ วัน day จาก Yahoo (แคชต่อการรัน) ; ผิดพลาด = None"""
    try:
        if "h" not in _CACHE:
            _CACHE["h"] = {k: fetch(s, "1mo", "1h") for k, s in SYMBOLS.items()}
            _CACHE["d"] = {k: fetch(s, "3mo", "1d") for k, s in SYMBOLS.items()}
        return features(day, _CACHE["h"], _CACHE["d"])
    except Exception as e:                                         # noqa: BLE001
        print(f"[CRUDE] ดึงราคาน้ำมันดิบไม่สำเร็จ: {e}")
        _CACHE["h"] = _CACHE["d"] = None
        return None


def load_model():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), MODEL_FILE)
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def shadow(model: dict, fuel: str, xx: np.ndarray, ref) -> dict | None:
    """{tier, p} ของเงา 48 ชม. ; xx = เวกเตอร์ชุดเดียวกับโมเดลหลักของ key นั้น"""
    import model as M
    m = (model or {}).get(KEYS.get(fuel, ("",))[0])
    if not m or pd.Timestamp(ref).strftime("%H:%M") != "20:30":
        return None
    c = live_features(pd.Timestamp(ref).normalize())
    if c is None:
        return None
    x = np.append(np.asarray(xx, dtype=float), c)
    p = {k: float(M.predict_proba(m[k], x)[0]) for k in ("r10", "f10", "r40", "f40")}
    return {"tier": M.classify_outlook(p["r10"], p["f10"], p["r40"], p["f40"]), "p": p}


def fit(data_dir: str, hourly: dict, daily: dict) -> dict:
    """ฝึก 4 โมเดล (r10 , f10 , r40 , f40) ต่อชนิด บนข้อมูลทั้งหมด (โครงเดียวกับโมเดลหลัก 48 ชม.)"""
    import exp_headsup_rate as X
    import fit_model as F
    import model as M
    import signals as S
    prices, tables = F.load(data_dir)
    book = S.PriceBook(prices)
    out = {"features": list(FEATURES), "trained_at": pd.Timestamp.now().strftime("%Y-%m-%d")}
    for fuel, (key, kind) in KEYS.items():
        df = F.build_outlook_dataset(book, tables, fuel, 48, M.OUTLOOK_REF_HOUR, v2=(kind != "v1s"))
        Xm = np.column_stack([X.base_matrix(df, kind), np.vstack([features(d, hourly, daily) for d in pd.to_datetime(df.date)])])
        y = df.y.to_numpy()
        out[key] = {k: M.fit_logistic(Xm, t.astype(float)) for k, t in (("r10", y >= M.OUTLOOK_SMALL), ("f10", y <= -M.OUTLOOK_SMALL),
                                                                          ("r40", y >= M.OUTLOOK_BIG), ("f40", y <= -M.OUTLOOK_BIG))}
        out[key]["n"] = int(len(y))
        out[key]["to"] = str(pd.to_datetime(df.date).max().date())
    return out


if __name__ == "__main__":                                        # python crude.py fit <data_dir>
    import sys
    if len(sys.argv) >= 3 and sys.argv[1] == "fit":
        h = {k: fetch(s, "730d", "1h") for k, s in SYMBOLS.items()}
        d = {k: fetch(s, "5y", "1d") for k, s in SYMBOLS.items()}
        m = fit(sys.argv[2], h, d)
        with open(MODEL_FILE, "w", encoding="utf-8") as fh:
            json.dump(m, fh, ensure_ascii=False, indent=1)
        print({k: (v["n"], v["to"]) for k, v in m.items() if isinstance(v, dict) and "n" in v})
