"""
พยากรณ์ราคาขายปลีก (ทดลอง ยังไม่พิสูจน์) — ต่อยอดจากการ์ดราคาขายส่ง (WS) ของ EPPO

หลักการ : ปลีกไม่ได้ตามราคาส่งตรง ๆ ปรับเป็นก้อนเอง (ประมาณ 28% ของวัน ขนาดมัธยฐาน ~0.75–0.80 บาท/ลิตร ไม่ปรับวันอาทิตย์)
  1) เอาความน่าจะเป็นของ WS วันเป้าหมาย (ลง/นิ่ง/ขึ้น จากการ์ด) คูณกับ "ความถี่ที่ปลีกปรับในวันเดียวกันเมื่อ WS เป็นสถานะนั้น" จากข้อมูล EPPO ย้อนหลัง (smoothing)
  2) ปรับด้วยอัตราการปรับของปลีกตามวันในสัปดาห์ (เมื่อมีข้อมูลวันนั้น >= MIN_DOW_N วัน)
  ไม่มีตัวแปรที่จูนเอง : ทุกตัวเลขมาจากความถี่ในข้อมูล จึงรายงาน n เสมอ ; ความแม่นของ WS เองยังไม่พิสูจน์ ปลีกจึงไม่ดีกว่านั้น

ข้อมูลเข้า : DataFrame จาก diag_rule_backtest.eppo_daily (day, fuel, ws, mm, retail, ...) ไม่นับแถว CARRIED
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

MOVE = 0.10                 # ขยับ >= นี้ถือเป็นขึ้น/ลง (เกณฑ์เดียวกับ WS ในการ์ด)
ALPHA = 1.0                 # Laplace smoothing
MIN_DOW_N = 10
CALL_P, CALL_GAP, FLAT_P = 0.35, 0.15, 0.60
CLASSES = ("ลง", "นิ่ง", "ขึ้น")


def classify(d: float, thr: float = MOVE) -> str:
    return "ลง" if d <= -thr else "ขึ้น" if d >= thr else "นิ่ง"


def history(eppo: pd.DataFrame, fuel: str) -> pd.DataFrame:
    """คู่วันติดกัน (t-1, t) : s = สถานะ WS ของวัน t, r = ชนิดการเปลี่ยนของปลีก, dr = ปลีกเปลี่ยนกี่บาท, dow"""
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    rows = []
    for day, r in g.iterrows():
        prev = day - pd.Timedelta(days=1)
        if prev not in g.index:
            continue
        dws, dr = float(r.ws - g.ws[prev]), float(r.retail - g.retail[prev])
        rows.append((day, classify(dws), classify(dr), dr, day.dayofweek))
    return pd.DataFrame(rows, columns=["day", "s", "r", "dr", "dow"])


def transition(h: pd.DataFrame) -> dict:
    """P(ปลีกของวันเดียวกัน | สถานะ WS) แบบ smoothing"""
    out = {}
    for s in CLASSES:
        x = h[h.s == s]
        n = len(x)
        out[s] = {r: (int((x.r == r).sum()) + ALPHA) / (n + ALPHA * len(CLASSES)) for r in CLASSES}
        out[s]["n"] = n
    return out


def dow_scale(h: pd.DataFrame, weekday: int) -> tuple:
    """(ตัวคูณโอกาสปรับ, n วันนั้น) : อัตราปรับของวันนั้น (smoothing) / อัตราปรับรวม ; ข้อมูลน้อย = 1.0"""
    x = h[h.dow == weekday]
    if len(x) < MIN_DOW_N or h.empty:
        return 1.0, len(x)
    rate_all = ((h.r != "นิ่ง").sum() + 1) / (len(h) + 2)
    rate_dow = ((x.r != "นิ่ง").sum() + 1) / (len(x) + 2)
    return float(np.clip(rate_dow / rate_all, 0.1, 2.0)), len(x)


def move_sizes(h: pd.DataFrame) -> dict:
    """ขนาดการปรับของปลีกเมื่อปรับ (บาท/ลิตร, ค่าสัมบูรณ์) แยกทิศ : มัธยฐาน, p25, p75, n"""
    out = {}
    for name in ("ลง", "ขึ้น"):
        v = h[h.r == name].dr.abs()
        out[name] = {"med": float(v.median()), "p25": float(v.quantile(.25)), "p75": float(v.quantile(.75)), "n": int(len(v))} if len(v) >= 5 else None
    return out


def retail_probs(p_ws: dict, trans: dict, scale: float = 1.0) -> dict:
    mix = {r: sum(p_ws[s] * trans[s][r] for s in CLASSES) for r in CLASSES}
    pd_, pu = min(mix["ลง"] * scale, 0.95), min(mix["ขึ้น"] * scale, 0.95)
    if pd_ + pu > 0.98:
        k = 0.98 / (pd_ + pu)
        pd_, pu = pd_ * k, pu * k
    return {"ลง": pd_, "นิ่ง": 1.0 - pd_ - pu, "ขึ้น": pu}


def decide(p: dict) -> str:
    if p["นิ่ง"] >= FLAT_P:
        return "นิ่ง"
    d, u = p["ลง"], p["ขึ้น"]
    if d >= CALL_P and d - u >= CALL_GAP:
        return "ลง"
    if u >= CALL_P and u - d >= CALL_GAP:
        return "ขึ้น"
    return "ไม่ชัด"


def size_phrase(sz: dict | None) -> str:
    return f"ถ้าปรับ มัธยฐาน {sz['med']:.2f} บาท/ลิตร (ช่วงที่พบบ่อย {sz['p25']:.2f}–{sz['p75']:.2f})" if sz else ""


def forecast(eppo: pd.DataFrame, fuel: str, p_ws: dict, target_day: pd.Timestamp, retail_base: float | None) -> dict | None:
    """p_ws = {'ลง','นิ่ง','ขึ้น'} ของ WS วันเป้าหมาย (จากการ์ด) ; None ถ้าประวัติไม่พอ"""
    h = history(eppo, fuel)
    if len(h) < 40 or any(k not in p_ws for k in CLASSES):
        return None
    scale, n_dow = dow_scale(h, pd.Timestamp(target_day).dayofweek)
    p = retail_probs(p_ws, transition(h), scale)
    sizes = move_sizes(h)
    call = decide(p)
    sz = sizes.get(call) if call in ("ลง", "ขึ้น") else None
    size_text = size_phrase(sz)
    return {"p_down": p["ลง"], "p_flat": p["นิ่ง"], "p_up": p["ขึ้น"], "call": call, "size_text": size_text,
            "size_med": sz["med"] if sz else "", "retail_base": "" if retail_base is None else float(retail_base),
            "n_hist": int(len(h)), "dow_scale": round(scale, 2), "dow_n": n_dow}


# ---------- โมเดลจากสัญญาณ Jobber (ดู exp_retail_search.py) ----------
SIGNAL_FEATURES = ("up_n", "dn_n", "close_last", "fund_next")
SIGNAL_CLIPS = {"up_n": (0, 4), "dn_n": (0, 4), "close_last": (-8.0, 8.0), "fund_next": (-3.0, 3.0)}
SIGNAL_HOUR = 20.5          # สัญญาณของคืนก่อนวันเป้าหมาย ตัดที่ 20:30


def signal_features(tables, fuel: str, day: pd.Timestamp, fund_asof: pd.Timestamp = None) -> dict:
    """สัญญาณ ณ 20:30 ของวัน day (วันก่อนวันเป้าหมาย) — ใช้เฉพาะข้อความที่โพสต์ก่อนเวลานั้น ; fund_asof = นับประกาศกองทุนที่ออกถึงเวลานี้ (ดู signals.build_features)"""
    import signals as S
    f = S.build_features(pd.Timestamp(day).normalize() + pd.Timedelta(hours=SIGNAL_HOUR), tables, fuel, fund_asof)
    return {k: f.get(k) for k in SIGNAL_FEATURES}


def signal_vector(f: dict) -> np.ndarray:
    out = []
    for k in SIGNAL_FEATURES:
        v = f.get(k)
        v = 0.0 if v is None or (isinstance(v, float) and np.isnan(v)) else float(v)
        out.append(min(max(v, SIGNAL_CLIPS[k][0]), SIGNAL_CLIPS[k][1]))
    return np.array(out)


SIGNAL_MODEL_FILE = "retail_signal_model.json"

# ---------- เตือน "โอกาสปรับสูงกว่าปกติ" เมื่อคำทายหลักยังเป็น นิ่ง/ไม่ชัด (เฉพาะแสดงผล ไม่เปลี่ยนคำทาย) ----------
# ที่มา : 18/11/2026 ปลีกลดจริง แต่คำทาย = นิ่ง ทั้งที่โอกาสลงขึ้นจาก 2.5% เป็น 17% (ดีเซล) ; ระบบแสดงแค่ "นิ่ง"
# เกณฑ์ : โอกาส ≥ ELEVATED_MIN_P และ ≥ ELEVATED_RATIO × ความถี่ในอดีต (ELEVATED_BASE)
# เปิดเฉพาะฝั่งที่ walk-forward (502 วัน 04/2024–10/2026 ; โมเดลสัญญาณที่ใช้จริง) แสดงว่าวันที่เตือนปรับจริงบ่อยกว่าวันที่ไม่เตือนชัดเจน
#   (ชนิด, ฝั่ง) : (จำนวนวันที่เตือน, อัตราที่ปรับจริงในวันที่เตือน, อัตราในวันที่ไม่เตือนแต่ทาย นิ่ง)
#   G95 ฝั่งขึ้น : เตือน 43 วัน ปรับจริง 9% เทียบ 8% → ไม่เปิด ; เกณฑ์เลือกหลังดูผลชุดนี้ จึงยังต้องติดตามผลจริง
ELEVATED_MIN_P, ELEVATED_RATIO = 0.15, 2.0
ELEVATED_EVIDENCE = {("B7", "ลง"): (15, 0.20, 0.031), ("B7", "ขึ้น"): (10, 0.60, 0.031), ("G95", "ลง"): (56, 0.21, 0.084)}


# ความถี่ในอดีตที่ใช้ตั้งเกณฑ์เตือน — ตรึงตามข้อมูลที่ใช้ทดสอบเกณฑ์ (โมเดลรุ่นฝึกถึง 20/10/2026 : n=552 ; ดีเซล ลง 18 ขึ้น 24 ; G95 ลง 56 ขึ้น 55)
# เดิมอ่านจาก retail_signal_model.json ; ตรึงไว้ 30/11/2026 เมื่อฝึกใหม่ (ทางเลือก B) เพื่อไม่ให้เกณฑ์เตือนเลื่อนเองโดยไม่ได้ทดสอบ
ELEVATED_BASE = {"B7": {"ลง": 18 / 552, "ขึ้น": 24 / 552}, "G95": {"ลง": 56 / 552, "ขึ้น": 55 / 552}}


def base_rates(fuel: str) -> dict:
    """ความถี่ในอดีตที่ปลีกลง/ขึ้น ≥ 10 สต. (ข้อมูลที่ใช้ทดสอบเกณฑ์เตือน)"""
    return ELEVATED_BASE.get(fuel, {})


def elevated(fuel: str, call: str, p_down, p_up, model: str = "SIG"):
    """คืน {dir, p, base, n, hit, other} ถ้าคำทายเป็น นิ่ง/ไม่ชัด แต่โอกาสฝั่งหนึ่งสูงกว่าปกติตามเกณฑ์ ; ไม่เข้าเกณฑ์ = None
    ใช้กับคำทายจากโมเดลสัญญาณเท่านั้น (model = SIG) เพราะหลักฐานย้อนหลังวัดจากโมเดลนี้"""
    if str(model or "").strip() != "SIG" or str(call or "").strip() not in ("นิ่ง", "ไม่ชัด"):
        return None
    base = base_rates(fuel)
    best = None
    for d, p in (("ลง", p_down), ("ขึ้น", p_up)):
        try:
            p = float(p)
        except (TypeError, ValueError):
            continue
        ev = ELEVATED_EVIDENCE.get((fuel, d))
        if ev is None or d not in base or p != p:
            continue
        if p >= max(ELEVATED_MIN_P, ELEVATED_RATIO * base[d]) and (best is None or p > best["p"]):
            best = {"dir": d, "p": p, "base": base[d], "n": ev[0], "hit": ev[1], "other": ev[2]}
    return best


def elevated_text(e: dict) -> str:
    return (f"⚠️ โอกาสปรับ{e['dir']}สูงกว่าปกติ {e['p']:.0%} (ปกติ ~{e['base']:.0%}) · "
            f"ย้อนหลังวันที่เตือนแบบนี้ ปลีกปรับ{e['dir']}จริง {e['hit']:.0%} ของครั้ง (วันอื่น ~{e['other']:.0%})")

WS_SIGNAL_MODEL_FILE = "ws_signal_model.json"       # เป้า = ราคาขายส่ง EPPO ; ฝึกเฉพาะปี 2026 (กลไกกองทุนต่างจากปีก่อน ดู exp_ws_search.py)
WS_TRAIN_FROM = "2026-01-01"
LONG_HISTORY_FILE = "data/eppo_daily_long.csv"
# โมเดลฝั่ง "ลง" ของราคาปลีก ใช้ระดับกองทุน (บาท/ลิตร จากโครงสร้างราคา EPPO ของวันก่อนวันเป้าหมาย) เพิ่มอีกตัว เฉพาะชนิดที่ผ่านเกณฑ์
# exp_leads.py (17/11/2026 ; เจ้าของระบบอนุมัติ) : G95 AUC ฝั่งลง 0.63 → 0.68 , Brier ดีขึ้นโดยช่วงเชื่อมั่นไม่คร่อมศูนย์ ; ดีเซลไม่ผ่าน จึงไม่ใช้
DOWN_FUND_FUELS = ("G95",)
FUND_CLIP = (-25.0, 25.0)
FUND_MAX_AGE_DAYS = 4       # ใช้ค่ากองทุนของไฟล์ EPPO ล่าสุดที่ไม่เก่ากว่านี้ (ไม่มีไฟล์เสาร์–อาทิตย์) ; เก่ากว่านี้ถอยไปใช้โมเดลฝั่งลงชุดเดิม
SIGNAL_MAX_AGE_H = 12.0     # ฟีดสัญญาณต้องมีข้อความใหม่ภายในกี่ชั่วโมงก่อนเวลาตัด จึงถือว่าใช้ได้


def long_history(eppo: pd.DataFrame, path: str = None) -> pd.DataFrame:
    """ต่อประวัติราคาจากไฟล์โครงสร้างราคา EPPO (ตั้งแต่ปลายปี 2023) ไว้หน้าข้อมูลในชีท — ใช้เฉพาะวันที่ก่อนวันแรกของชีท จึงไม่ทับค่าในชีท
    เหตุผล : ประวัติสั้น (ตั้งแต่ มี.ค. 2026) ทำให้ความถี่ที่ปลีกตาม WS สูงเกินจริง (ดูผลรอบ 2 ใน exp_retail_search.py)"""
    import os
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), LONG_HISTORY_FILE)
    try:
        old = pd.read_csv(path, parse_dates=["day"])
    except (OSError, ValueError):
        return eppo
    if eppo is None or eppo.empty:
        return old
    old = old[old.day < eppo.day.min()]
    cols = [c for c in eppo.columns if c in old.columns]
    return pd.concat([old[cols], eppo], ignore_index=True).sort_values(["fuel", "day"]).reset_index(drop=True)


# เจ้าของระบบ 30/11/2026 (ทางเลือก B) : น้ำหนัก fund_next ในโมเดลฝั่ง "ลง" ต้องไม่เป็นบวก (กองทุนเก็บเพิ่มพรุ่งนี้ต้องไม่ทำให้โอกาสปลีกลดสูงขึ้น)
# ที่มา : ฝึกใหม่ถึง 24/11 แล้วน้ำหนักดีเซลกลับทิศ −0.06 → +0.39 (exp_retail_down_eppo.py) ; ผลทดสอบดู exp_retail_retrain_b.py
DOWN_LOCK = {"fund_next": -1}


def fit_locked(X: np.ndarray, y: np.ndarray, lock: dict, names=SIGNAL_FEATURES) -> dict:
    """ฝึกโลจิสติกส์ ; ถ้าน้ำหนักตัวแปรใน lock ผิดทิศ (sign × w < 0) ฝึกใหม่โดยไม่ใช้ตัวแปรนั้น (น้ำหนัก = 0 ; mu/sd ของจริงเพื่อให้ใช้ X เดิมได้)"""
    import model as M
    m = M.fit_logistic(X, y)
    bad = [names.index(k) for k, sg in lock.items() if k in names and sg * m["w"][names.index(k)] < 0]
    if not bad:
        return m
    keep = [i for i in range(X.shape[1]) if i not in bad]
    r = M.fit_logistic(X[:, keep], y)
    w = np.zeros(X.shape[1])
    w[keep] = r["w"]
    mu, sd = X.mean(axis=0), X.std(axis=0)
    sd[sd < 1e-9] = 1.0
    mu[keep], sd[keep] = r["mu"], r["sd"]
    return {"w": w.tolist(), "b": r["b"], "mu": mu.tolist(), "sd": sd.tolist(), "locked": [names[i] for i in bad]}


def fit_signal_model(tables, eppo: pd.DataFrame, fuel: str, last_signal_day: pd.Timestamp, col: str = "retail", start=None, lock: bool = True) -> dict | None:
    """ฝึกโลจิสติกส์ 2 ตัว (ขึ้น/ลง >= MOVE) จากคู่วันติดกันของราคา (col = retail หรือ ws) + สัญญาณ 20:30 ของวันก่อน ; start = ใช้ข้อมูลตั้งแต่วันใด"""
    import model as M
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    if start is not None:
        g = g[g.index >= pd.Timestamp(start)]
    X, y, days = [], [], []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index or day > last_signal_day:
            continue
        X.append(signal_vector(signal_features(tables, fuel, day)))
        y.append(float(g[col][nxt] - r[col]))
        days.append(day)
    if len(y) < 100:
        return None
    X, y = np.vstack(X), np.array(y)
    yu, yd = (y >= MOVE).astype(float), (y <= -MOVE).astype(float)
    if not (0 < yu.sum() < len(y) and 0 < yd.sum() < len(y)):
        return None
    dlock = DOWN_LOCK if lock and col == "retail" else {}
    out = {"up": M.fit_logistic(X, yu), "down": fit_locked(X, yd, dlock), "n": int(len(y)), "n_up": int(yu.sum()), "n_down": int(yd.sum()),
           "from": str(min(days).date()), "to": str(max(days).date())}
    if col == "retail" and fuel in DOWN_FUND_FUELS and "fund" in g.columns:
        fund = np.array([float(g.fund[d]) for d in days])
        ok = ~np.isnan(fund)
        if ok.sum() >= 100 and 0 < yd[ok].sum() < ok.sum():
            out["down_fund"] = fit_locked(np.column_stack([X[ok], np.clip(fund[ok], *FUND_CLIP)]), yd[ok], dlock, SIGNAL_FEATURES + ("fund",))
            out["down_fund_n"] = int(ok.sum())
    return out


# ---------- เงา A2 : G95 ฝั่งขึ้น + "MOPS ปิดแรง × ผู้ค้าประกาศขึ้น" (เจ้าของระบบ 3/12/2026 : บันทึกคู่ขนาน ไม่แสดงในไลน์) ----------
# exp_retail_g95_up.py : ไม่ผ่านเกณฑ์ทั้งช่วง (แพ้ช่วง 2024–2025) แต่ปี 2026 ดีกว่าโมเดลที่ใช้ (AUC ขึ้น 0.676 → 0.702)
# → เก็บผลจริงเดินหน้าใน RetailFcLog (a2_p_up / a2_call) ก่อนพิจารณาใช้จริง
A2_MODEL_FILE = "retail_g95_a2_model.json"
A2_FUELS = ("G95",)


def a2_vector(tables, fuel: str, day: pd.Timestamp, fund_asof: pd.Timestamp = None) -> np.ndarray:
    """ตัวแปร A2 ณ 20:30 ของวัน day : SIGNAL_FEATURES + rate_up + push (ตรงกับ exp_retail_g95_up.dataset)"""
    import exp_headsup_rate as X
    x = signal_vector(signal_features(tables, fuel, day, fund_asof))
    rate = float(X.hu_features(tables, pd.Timestamp(day).normalize() + pd.Timedelta(hours=SIGNAL_HOUR), fuel)["rate_up"])
    up_n, close = x[SIGNAL_FEATURES.index("up_n")], x[SIGNAL_FEATURES.index("close_last")]
    return np.append(x, [rate, max(float(close), 0.0) * float(up_n > 0 or rate > 0)])


def fit_a2(tables, eppo: pd.DataFrame, fuel: str, last_signal_day: pd.Timestamp) -> dict | None:
    import model as M
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    X, y, days = [], [], []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index or day > last_signal_day:
            continue
        X.append(a2_vector(tables, fuel, day))
        y.append(float(g.retail[nxt] - r.retail))
        days.append(day)
    if len(y) < 100:
        return None
    yu = (np.array(y) >= MOVE).astype(float)
    return {"up": M.fit_logistic(np.vstack(X), yu), "n": len(y), "n_up": int(yu.sum()), "from": str(min(days).date()), "to": str(max(days).date())}


def a2_forecast(model: dict, tables, fuel: str, target_day: pd.Timestamp, p_down: float, fund_asof: pd.Timestamp = None) -> dict | None:
    """โอกาสขึ้นจาก A2 + โอกาสลงของโมเดลที่ใช้จริง → {p_up, call} ; ไม่มีโมเดล = None"""
    import model as M
    m = (model or {}).get(fuel)
    if not m or p_down is None:
        return None
    eve = pd.Timestamp(target_day).normalize() - pd.Timedelta(days=1)
    pu, pd_ = float(M.predict_proba(m["up"], a2_vector(tables, fuel, eve, fund_asof))[0]), float(p_down)
    if pu + pd_ > 0.98:
        pu = pu * 0.98 / (pu + pd_)
        pd_ = 0.98 - pu
    return {"p_up": pu, "call": decide({"ลง": pd_, "นิ่ง": 1.0 - pu - pd_, "ขึ้น": pu})}


# ---------- เงา A2F : A2 + ระดับกองทุน (F1) ฝึกเฉพาะปี 2026 (เจ้าของระบบ 3/12/2026 : "อ้างอิงช่วงหลังวิกฤตเป็นหลัก") ----------
# ช่วง พ.ค.–ธ.ค. 2026 (ดูหลังเห็นผล ; วันขึ้นจริง 11 วัน) : AUC ขึ้น โมเดลที่ใช้ 0.69 → A2F 0.85 , Brier 0.0892 → 0.0697
# เกณฑ์ใช้จริง (ตั้งไว้ล่วงหน้า 3/12/2026 ; วัดจากผลจริงเดินหน้าใน RetailFcLog ตั้งแต่ 4/12/2026) — เมื่อ G95 ขึ้นจริงครบ 8 วัน หรือครบ 2 เดือน (3/2/2027) :
#   1) Brier ฝั่งขึ้นของ A2F ต่ำกว่าโมเดลที่ใช้ ; 2) วันที่ขึ้นจริงที่ a2f_call = "ขึ้น" มากกว่า call ของโมเดลที่ใช้ ;
#   3) จำนวนครั้งที่ a2f_call = "ขึ้น" แต่ไม่ขึ้นจริง ไม่มากกว่าของโมเดลที่ใช้ — ผ่านทุกข้อ → เสนอเจ้าของระบบให้เป็นตัวหลักของ G95 ฝั่งขึ้น
#   วัดเกณฑ์เดียวกันกับ a2f_call25 (เกณฑ์ทายขึ้น 25% ไม่สนกฎ FLAT_P ; exp_retail_up_threshold.py) แยกกัน — ข้อ 3 ของ call25 ยอมให้มากกว่าได้ไม่เกิน 3 ครั้งต่อ 100 วัน
A2F_UP_T, A2F_GAP = 0.25, 0.15
A2F_KEY = "G95_A2F"
A2F_TRAIN_FROM = "2026-01-01"
A2F_CLIP = (-30.0, 30.0)


def a2f_vector(tables, fuel: str, day: pd.Timestamp, fund_lvl, fill: float, fund_asof: pd.Timestamp = None) -> np.ndarray:
    lvl = fill if fund_lvl is None or (isinstance(fund_lvl, float) and np.isnan(fund_lvl)) else float(fund_lvl)
    return np.append(a2_vector(tables, fuel, day, fund_asof), min(max(lvl, A2F_CLIP[0]), A2F_CLIP[1]))


def fit_a2f(tables, eppo: pd.DataFrame, fuel: str, last_signal_day: pd.Timestamp) -> dict | None:
    import model as M
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").sort_index()
    g = g[g.index >= pd.Timestamp(A2F_TRAIN_FROM)]
    fill = float(g.fund.median())
    X, y, days = [], [], []
    for day, r in g.iterrows():
        nxt = day + pd.Timedelta(days=1)
        if nxt not in g.index or day > last_signal_day:
            continue
        X.append(a2f_vector(tables, fuel, day, r.fund if pd.notna(r.fund) else None, fill))
        y.append(float(g.retail[nxt] - r.retail))
        days.append(day)
    if len(y) < 60:
        return None
    yu = (np.array(y) >= MOVE).astype(float)
    return {"up": M.fit_logistic(np.vstack(X), yu), "fund_fill": fill, "n": len(y), "n_up": int(yu.sum()),
            "from": str(min(days).date()), "to": str(max(days).date())}


def a2f_forecast(model: dict, tables, fuel: str, target_day: pd.Timestamp, p_down: float, eppo: pd.DataFrame = None,
                 fund_asof: pd.Timestamp = None) -> dict | None:
    import model as M
    m = (model or {}).get(A2F_KEY) if fuel == "G95" else None
    if not m or p_down is None:
        return None
    eve = pd.Timestamp(target_day).normalize() - pd.Timedelta(days=1)
    x = a2f_vector(tables, fuel, eve, fund_level(eppo, fuel, eve), m["fund_fill"], fund_asof)
    pu, pd_ = float(M.predict_proba(m["up"], x)[0]), float(p_down)
    if pu + pd_ > 0.98:
        pu = pu * 0.98 / (pu + pd_)
        pd_ = 0.98 - pu
    call = decide({"ลง": pd_, "นิ่ง": 1.0 - pu - pd_, "ขึ้น": pu})
    return {"p_up": pu, "call": call, "call25": "ขึ้น" if pu >= A2F_UP_T and pu - pd_ >= A2F_GAP else call}


def fund_level(eppo: pd.DataFrame, fuel: str, eve: pd.Timestamp):
    """ระดับกองทุน (บาท/ลิตร) ของไฟล์ EPPO ล่าสุดที่วันที่ <= eve และไม่เก่ากว่า FUND_MAX_AGE_DAYS ; None ถ้าไม่มี"""
    if eppo is None or eppo.empty or "fund" not in eppo.columns:
        return None
    eve = pd.Timestamp(eve).normalize()
    g = eppo[(eppo.fuel == fuel) & (eppo.day <= eve) & (eppo.day >= eve - pd.Timedelta(days=FUND_MAX_AGE_DAYS)) & eppo.fund.notna()].sort_values("day")
    return None if g.empty else float(g.fund.iloc[-1])


def signals_fresh(tables, asof: pd.Timestamp) -> bool:
    """ฟีดสัญญาณ (ประกาศปรับราคา / MOPS ปิด / กองทุน) มีข้อความภายใน SIGNAL_MAX_AGE_H ก่อน asof หรือไม่"""
    newest = [df.ts[df.ts <= asof].max() for df in (tables.headsup, tables.mops_close, tables.fund) if not df.empty and (df.ts <= asof).any()]
    return bool(newest) and (asof - max(newest)) <= pd.Timedelta(hours=SIGNAL_MAX_AGE_H)


def signal_forecast(model: dict, tables, fuel: str, target_day: pd.Timestamp, eppo: pd.DataFrame = None, fund_asof: pd.Timestamp = None) -> dict | None:
    """ความน่าจะเป็นของปลีกวันเป้าหมายจากสัญญาณคืนก่อน (คำทายหลักตั้งแต่ 16/11/2026 ดู forecast_card.promote_signal) ; None ถ้าไม่มีโมเดล/ฟีดไม่สด"""
    import model as M
    m = (model or {}).get(fuel)
    eve = pd.Timestamp(target_day).normalize() - pd.Timedelta(days=1)
    asof = eve + pd.Timedelta(hours=SIGNAL_HOUR)
    if not m or not signals_fresh(tables, asof):
        return None
    if fund_asof is not None and not (fund_asof > asof and pd.Timestamp(fund_asof).normalize() == eve):
        fund_asof = None                                   # ใช้เฉพาะคืนก่อนวันเป้าหมาย หลัง 20:30
    feats = signal_features(tables, fuel, eve, fund_asof)
    x = signal_vector(feats)
    pu, pd_ = float(M.predict_proba(m["up"], x)[0]), float(M.predict_proba(m["down"], x)[0])
    fund = fund_level(eppo, fuel, eve) if m.get("down_fund") else None          # โมเดลฝั่งลงที่มีระดับกองทุน (ถ้ามีโมเดลและมีค่ากองทุนที่สดพอ)
    if fund is not None:
        pd_ = float(M.predict_proba(m["down_fund"], np.append(x, min(max(fund, FUND_CLIP[0]), FUND_CLIP[1])))[0])
    if pu + pd_ > 0.98:
        k = 0.98 / (pu + pd_)
        pu, pd_ = pu * k, pd_ * k
    p = {"ลง": pd_, "นิ่ง": 1.0 - pu - pd_, "ขึ้น": pu}
    return {"p_down": pd_, "p_flat": p["นิ่ง"], "p_up": pu, "call": decide(p), "down_model": "fund" if fund is not None else "base",
            "reason": signal_reason(feats)}


def signal_reason(f: dict) -> str:
    """เหตุผลสั้นจากตัวแปรที่โมเดลสัญญาณใช้จริง (ข้อความในกลุ่มไลน์คืนนั้น) — บอกข้อมูล ไม่ได้บอกน้ำหนักของโมเดล"""
    num = lambda k: (None if f.get(k) is None or (isinstance(f.get(k), float) and np.isnan(f.get(k))) else float(f.get(k)))
    up, dn, close, fund = num("up_n") or 0, num("dn_n") or 0, num("close_last"), num("fund_next")
    out = []
    if up or dn:
        out.append(f"ผู้ค้าประกาศปรับขึ้น {int(up)} ราย / ลง {int(dn)} ราย")
    if close is not None and abs(close) >= 0.5:
        out.append(f"MOPS ปิดล่าสุด {close:+.2f} USD/bbl")
    if fund:
        out.append(f"กองทุนมีผลพรุ่งนี้ {fund:+.2f} บาท/ลิตร")
    return " · ".join(out) if out else "คืนนี้ไม่มีประกาศปรับราคา และ MOPS ขยับน้อย"


def main(argv):
    """python retail_forecast.py fit <data_dir ของ jobber> [eppo_daily.csv] → เขียน retail_signal_model.json"""
    import json
    import fit_model as F
    _, tables = F.load(argv[1])
    eppo = pd.read_csv(argv[2] if len(argv) > 2 else LONG_HISTORY_FILE, parse_dates=["day"])
    last = tables.headsup.ts.max().normalize() - pd.Timedelta(days=1)
    out = {"features": list(SIGNAL_FEATURES), "move": MOVE, "signal_hour": SIGNAL_HOUR}
    for fuel in ("B7", "G95"):
        m = fit_signal_model(tables, eppo, fuel, last)
        if m:
            out[fuel] = m
            print(f"{fuel}: n={m['n']} ({m['from']} ถึง {m['to']}) ขึ้น {m['n_up']} ลง {m['n_down']} ; w ขึ้น {np.round(m['up']['w'], 2).tolist()} ; w ลง {np.round(m['down']['w'], 2).tolist()}")
    with open(SIGNAL_MODEL_FILE, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    ws = {"features": list(SIGNAL_FEATURES), "move": MOVE, "signal_hour": SIGNAL_HOUR, "target": "ws", "train_from": WS_TRAIN_FROM}
    for fuel in ("B7", "G95"):
        m = fit_signal_model(tables, eppo, fuel, last, col="ws", start=WS_TRAIN_FROM)
        if m:
            ws[fuel] = m
            print(f"WS {fuel}: n={m['n']} ({m['from']} ถึง {m['to']}) ขึ้น {m['n_up']} ลง {m['n_down']} ; w ขึ้น {np.round(m['up']['w'], 2).tolist()} ; w ลง {np.round(m['down']['w'], 2).tolist()}")
    with open(WS_SIGNAL_MODEL_FILE, "w", encoding="utf-8") as fh:
        json.dump(ws, fh, ensure_ascii=False, indent=1)


def outcome(eppo: pd.DataFrame, fuel: str, target_day: pd.Timestamp):
    """(ปลีกเปลี่ยนกี่บาท, ชนิด) ของวันเป้าหมายเทียบวันก่อน ; None ถ้ายังไม่มีข้อมูลวันนั้น"""
    g = eppo[eppo.fuel == fuel].drop_duplicates("day", keep="last").set_index("day").retail
    t = pd.Timestamp(target_day).normalize()
    if t not in g.index or (t - pd.Timedelta(days=1)) not in g.index:
        return None
    d = float(g[t] - g[t - pd.Timedelta(days=1)])
    return round(d, 2), classify(d)


if __name__ == "__main__":
    import sys
    if len(sys.argv) >= 3 and sys.argv[1] == "fit":
        main(sys.argv[1:])
