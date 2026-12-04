"""
การ์ดพยากรณ์ประจำรอบ (โหมดเงา) — สร้างรายงาน "ต้นทุนหน้าคลัง / ราคาปลีก / เหตุผล / คำแนะนำ" ต่อชนิดน้ำมัน บันทึกลงแท็บ ForecastCardLog
แล้วเติมผลจริงของวันถัดไปเพื่อวัดว่าที่เขียนไว้ถูกแค่ไหน — ไม่ส่งข้อความใด ๆ ไม่กระทบการตัดสินใจจริง

รอบ : 11:00 (ย้ายจาก 16:00; ก่อนช่วงที่ราคามักลง 09:00–15:59 ส่วนใหญ่) (เดิม: หลัง MOPS ปิด ก่อนจุดแตะ 16:30 — ประกาศกองทุนของวันถัดไปมักยังไม่ออก) และ 21:30 (หลังประกาศกองทุนที่ออก ~19:18–21:14)
หลักการเขียน : ไม่ฟันธงตัวเลขเดียว — ให้ "ช่วง + โอกาส" จากการกระจายของความคลาดเคลื่อน walk-forward (diag_wf_components) ;
              โอกาสลง/ขึ้น (≥ 10 สต.) < 50% หรือสองฝั่งต่างกันน้อย = "ไม่ชัดเจน" ไม่ฟันธง ; ปลีกยังไม่พยากรณ์ (ไม่มีหลักฐานย้อนหลังเพียงพอ)
ข้อจำกัด : ต้นทุนหน้าคลังอ้างอิง WHOLESALE ของ EPPO (ขยับเป็นขั้น) ; เวลาปรับมาจากราคารายชั่วโมงของ PriceLog ~50 วัน (เวลามีผลของราคาบางส่วนไม่ทราบ) ;
          ประกาศกองทุนเบนซินยังจับคู่กับ G95 ไม่ได้ (ใช้เฉพาะดีเซล) ; คำแนะนำเวลาซื้อยังไม่ผ่านการพิสูจน์เดินหน้า (TapRecLog กำลังวัด)

ใช้: python forecast_card.py [11:00|21:30] [--dry]    (ต้องมี SA_EMAIL / SA_PRIVATE_KEY ; ไม่ระบุรอบ → เลือกตามเวลาไทย ; --dry = พิมพ์การ์ดเท่านั้น ไม่เขียนชีท)
"""
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from common import OILBOT_SHEET_ID, SHEET_ID, TABS, TZ_NAME, ensure_tab, get_token, set_number_format, SheetBatch, sheets_append, sheets_get, sheets_update, to_ts
from diag_rule_backtest import MEDIAN_MM, add_deltas, eppo_daily, mops_daily, wti_daily
from diag_wf_components import FEATS, build_dataset, eppo_components, ridge_fit, walk_forward
from ingest import cell_time
import retail_forecast as RF
from pricelog_frame import build_frame
from tap_policy import DEPOTS, GRID_STEP, depot_series, price_at

FUEL_TH = {"B7": "ดีเซล", "G95": "แก๊สโซฮอล์ 95"}
RETAIL_NAME = {"B7": "ดีเซล B7", "G95": "แก๊สโซฮอล์ 95"}
ROUNDS = ("11:00", "21:30")
UP = 0.10                              # ขยับ >= 10 สต. = ขึ้น/ลง
MIN_RESID = 30                         # ต้องมีความคลาดเคลื่อน walk-forward อย่างน้อยกี่ค่าจึงให้ความน่าจะเป็น
CALL_P, CALL_GAP = 0.50, 0.25          # ฟันธงทิศเมื่อโอกาสฝั่งนั้น >= 50% และนำอีกฝั่ง >= 25 จุด
SLOTS = (("ก่อนเที่ยงคืน (หลัง 20:30)", -3.5, 0.0), ("00:00–01:59", 0.0, 2.0), ("02:00–04:59", 2.0, 5.0), ("05:00–06:59", 5.0, 7.0),
         ("07:00–08:59", 7.0, 9.0), ("09:00–15:59", 9.0, 16.0), ("16:00–22:00", 16.0, 22.1))
SLOT_END_TXT = {"05:00–06:59": "07:00", "07:00–08:59": "09:00", "02:00–04:59": "05:00", "00:00–01:59": "02:00", "09:00–15:59": "16:00"}
SLOT_START_TXT = {"ก่อนเที่ยงคืน (หลัง 20:30)": "22:30", "00:00–01:59": "00:00", "02:00–04:59": "02:00", "05:00–06:59": "05:00", "07:00–08:59": "07:00"}
COLUMNS = ["card_id", "asof", "round", "fuel", "target_day", "mops_day", "m1", "m3", "w1", "w3", "mm_gap", "known_fund", "pred", "lo", "hi",
           "p_down", "p_flat", "p_up", "call", "confidence", "timing", "retail_now", "reasons", "recommendation", "model", "card_text",
           "outcome_dws", "outcome_cls", "right", "filled_at"]
OUT_FROM, OUT_TO = COLUMNS.index("outcome_dws"), COLUMNS.index("filled_at")
# คอลัมน์ต่อท้าย (หลังช่วงผลจริง ซึ่งคงตำแหน่งเดิมถึง AD) : เก็บทั้งสองวิธีไว้เทียบผลจริง — ridge_call = ทิศที่วิธี ridge จะฟันธง, sig_* = โมเดลสัญญาณ Jobber
ALT_KEYS = ["ridge_call", "sig_p_down", "sig_p_up", "sig_call", "sig_note"]
COLUMNS = COLUMNS + ALT_KEYS
OUT_LAST_COL = "AD"
LAST_COL = "AI"
# ผล exp_ws_search.py (2026-11-13, 78 วันทดสอบ) : วิธี ridge ฟันธงแล้วถูกเพียง ~1 ใน 4 (ดีเซล 16/64, G95 13/52) → ไม่ให้ฟันธงทิศอีก
# โมเดลสัญญาณผ่านเกณฑ์ครบเฉพาะ G95 → ใช้เป็นคำทายหลักของ G95 ; ดีเซล (ไม่ผ่านเกณฑ์ AUC ครึ่งหลัง) บันทึกคู่ขนานเท่านั้น
WS_SIGNAL_FUELS = ("G95",)
RIDGE_NOTE = "วิธีนี้ทดสอบย้อนหลังแล้วฟันธงถูกเพียงราว 1 ใน 4 จึงไม่ฟันธงทิศ และความน่าจะเป็นข้างต้นสูงเกินจริง"


def col_letter(i: int) -> str:
    return chr(65 + i) if i < 26 else "A" + chr(65 + i - 26)


# ---------- ข้อมูลเข้า ----------
def load_notices_full(values: list) -> pd.DataFrame:
    h = [str(x).strip() for x in values[0]]
    ix = {c: h.index(c) for c in ("msg_date", "msg_time", "effective_date", "diesel_old", "diesel_new")}
    rows = []
    for r in values[1:]:
        g = lambda c: r[ix[c]] if ix[c] < len(r) else ""
        md, ed = to_ts(g("msg_date")), to_ts(g("effective_date"))
        try:
            do, dn = float(g("diesel_old")), float(g("diesel_new"))
        except (TypeError, ValueError):
            continue
        if not pd.isna(md) and not pd.isna(ed):
            rows.append((md.normalize(), str(cell_time(g("msg_time"))), ed.normalize(), do, dn))
    return pd.DataFrame(rows, columns=["msg_day", "msg_time", "eff_day", "old", "new"]).sort_values(["msg_day", "msg_time"]).reset_index(drop=True)


PROB_CAP = 0.75   # เพดานความน่าจะเป็นที่แสดง จนกว่าจะผ่านการทดสอบเดินหน้า


def known_fund_change(notices: pd.DataFrame, fuel: str, target: pd.Timestamp):
    """การเปลี่ยนของกองทุน (บาท/ลิตร) ที่มีผลวัน target ตามประกาศล่าสุด ; None = ไม่ทราบ/ไม่มีประกาศ (เบนซินจับคู่ไม่ได้ จึงคืน None เสมอ)"""
    if fuel != "B7" or notices.empty:
        return None
    n = notices[notices.eff_day == target]
    return float(n.iloc[-1].new - n.iloc[-1].old) if len(n) else None


def current_features(mops: pd.DataFrame, wti: pd.DataFrame, eppo: pd.DataFrame, fuel: str):
    m = mops[mops.fuel == fuel].set_index("day")["mops"].sort_index()
    if len(m) < 5:
        return None
    carried = False
    if len(m) >= 2 and float(m.iloc[-1]) == float(m.iloc[-2]):          # ราคาปิดซ้ำเท่าเดิมเป๊ะ = แถวที่ลากค่าเดิมมา/ยังไม่อัปเดต → ไม่ใช้
        m, carried = m.iloc[:-1], True
    f = add_deltas(m).dropna()
    t = f.index[-1]
    w = wti.set_index("day")["wti"].sort_index()
    w = w[w.index <= t]
    e = eppo[eppo.fuel == fuel].sort_values("day")
    if len(w) < 4 or e.empty:
        return None
    last = e.iloc[-1]
    return {"carried": carried, "mops_day": t, "m1": float(f.loc[t, "d1"]), "m3": float(f.loc[t, "d3"]), "w1": float(w.diff(1).iloc[-1]), "w3": float(w.diff(3).iloc[-1]),
            "mm_gap": float(last.mm - MEDIAN_MM[fuel]), "eppo_day": last.day, "ws": float(last.ws), "fund": float(last.fund)}


def fit_predict(ds: pd.DataFrame, fuel: str, feats: dict, known):
    """(pred, residuals, ชื่อโมเดล) — มีประกาศกองทุนที่ทราบ → โมเดล C (ฟีเจอร์ + Δกองทุน/ภาษีที่ประกาศ) ; ไม่ทราบ → DIRECT (ฟีเจอร์อย่างเดียว)"""
    g = ds[ds.fuel == fuel].sort_values("day")
    wf = walk_forward(ds)
    wf = wf[wf.fuel == fuel]
    x = np.array([feats[c] for c in FEATS], dtype=float)
    X = g[FEATS].to_numpy(float)
    if known is None:
        return float(ridge_fit(X, g.dws.to_numpy(float))(x)[0]), (wf.actual - wf.DIRECT).to_numpy(float), "DIRECT"
    pred = ridge_fit(np.c_[X, g.dknown.to_numpy(float)], g.dws.to_numpy(float))(np.r_[x, known])[0]
    return float(pred), (wf.actual - wf.C).to_numpy(float), "C"


def out_of_range(ds: pd.DataFrame, fuel: str, feats: dict) -> list:
    """ฟีเจอร์ที่อยู่นอกช่วงที่โมเดลเคยเห็น (|ค่า| เกินค่าสูงสุดในข้อมูลฝึก) — โมเดลเชิงเส้นจะขยายคำทายเกินจริงและความน่าจะเป็นมั่นใจเกิน"""
    g = ds[ds.fuel == fuel]
    return [c for c in ("m1", "m3", "w1", "w3") if len(g) and abs(feats[c]) > g[c].abs().max()]


def cap_confidence(conf: str, oor: list) -> str:
    """ยังไม่ผ่านการทดสอบเดินหน้า → สูงสุด 'กลาง' ; ฟีเจอร์นอกช่วงที่เคยเห็น → 'ต่ำ'"""
    if oor:
        return "ต่ำ"
    return "กลาง" if conf == "สูง" else conf


def probabilities(pred: float, resid: np.ndarray) -> dict:
    if len(resid) < MIN_RESID:
        return {}
    s = pred + resid
    out = {"p_down": float((s <= -UP).mean()), "p_up": float((s >= UP).mean()), "p_flat": float(((s > -UP) & (s < UP)).mean()),
           "lo": float(np.percentile(s, 20)), "hi": float(np.percentile(s, 80)), "capped": False}
    return cap_probs(out)


def cap_probs(p: dict, cap: float = None) -> dict:
    """ยังไม่ผ่านการทดสอบเดินหน้า (lift จริง ~2 เท่า) → ไม่แสดงความน่าจะเป็นเกินเพดาน ; ส่วนเกินกระจายให้ทิศอื่นตามสัดส่วน"""
    cap = PROB_CAP if cap is None else cap
    keys = ("p_down", "p_flat", "p_up")
    for k in keys:
        if p[k] > cap:
            excess = p[k] - cap
            others = [o for o in keys if o != k]
            tot = sum(p[o] for o in others)
            for o in others:
                p[o] += excess * (p[o] / tot if tot > 0 else 0.5)
            p[k] = cap
            p["capped"] = True
    return p


def decide(p: dict) -> tuple:
    """(ทิศ 'ลง'/'ขึ้น'/'ไม่ชัด', ความเชื่อมั่น 'สูง'/'กลาง'/'ต่ำ')"""
    if not p:
        return "ไม่ชัด", "ต่ำ"
    d, u = p["p_down"], p["p_up"]
    if d >= CALL_P and d - u >= CALL_GAP:
        return "ลง", ("สูง" if d >= 0.75 else "กลาง" if d >= 0.60 else "ต่ำ")
    if u >= CALL_P and u - d >= CALL_GAP:
        return "ขึ้น", ("สูง" if u >= 0.75 else "กลาง" if u >= 0.60 else "ต่ำ")
    return "ไม่ชัด", "ต่ำ"


# ---------- เวลาที่ราคาปรับ (จาก PriceLog) ----------
def change_time_profile(prices: pd.DataFrame, fuel: str, days: pd.DatetimeIndex, step_h: float = GRID_STEP) -> dict:
    """สัดส่วนวัน (ที่มีการขยับ) ที่ 'การขยับแรกในหน้าต่าง 20:30 วันก่อน → 22:00 วัน D' ตกช่วงเวลาไหน แยกตามทิศ ; ราคา = เฉลี่ยข้ามคลังหลักของค่าต่ำสุดข้ามจ๊อบเบอร์"""
    out = {"ลง": {}, "ขึ้น": {}, "n": {"ลง": 0, "ขึ้น": 0}}
    series = {d: depot_series(prices, d, fuel) for d in DEPOTS}
    for day in days:
        hrs = np.arange(-3.5, 22.0 + 1e-9, step_h)
        grid = pd.DatetimeIndex([day + pd.Timedelta(hours=h) for h in hrs])
        mat = np.vstack([price_at(s, grid) for s in series.values()])
        if (~np.isnan(mat)).sum(axis=0).min() < 3:
            continue
        with np.errstate(all="ignore"):
            avg = np.nanmean(mat, axis=0)
        diff = np.diff(avg)
        for sign, label in ((-1, "ลง"), (1, "ขึ้น")):
            idx = np.where(sign * diff >= UP)[0]
            if len(idx):
                h = hrs[idx[0] + 1]
                slot = next(n for n, a, b in SLOTS if a <= h < b)
                out[label][slot] = out[label].get(slot, 0) + 1
                out["n"][label] += 1
    return out


def timing_text(profile: dict, call: str) -> tuple:
    """('ช่วงเวลา: 05:00–06:59 (60%) / 07:00–08:59 (25%)', ช่วงเด่นสุด)"""
    if call not in ("ลง", "ขึ้น") or profile["n"][call] < 5:
        return "ยังไม่มีข้อมูลเวลาปรับเพียงพอ", None
    items = sorted(profile[call].items(), key=lambda kv: -kv[1])[:3]
    n = profile["n"][call]
    return "เวลาที่ผ่านมามักปรับ: " + " / ".join(f"{k} ({v / n:.0%})" for k, v in items) + f" (จาก {n} วัน ~50 วันล่าสุด ; เวลามีผลบางส่วนไม่ทราบ)", items[0][0]


def recommend(call: str, conf: str, top_slot, fuel: str) -> str:
    cav = " ข้อควรระวัง: คลังอาจจำกัดโควต้า/เวลาตัดรับออเดอร์ (ยังไม่รวมในการคำนวณ)"
    if call == "ลง":
        after = SLOT_END_TXT.get(top_slot, "08:30") if top_slot else "08:30"
        return f"ชะลอการสั่งซื้อ รอซื้อหลัง {after}" + ("" if conf != "ต่ำ" else " (ความเชื่อมั่นต่ำ)") + cav
    if call == "ขึ้น":
        before = SLOT_START_TXT.get(top_slot, "22:30") if top_slot else "22:30"
        return f"ควรซื้อก่อน {before}" + ("" if conf != "ต่ำ" else " (ความเชื่อมั่นต่ำ)") + cav
    return "ไม่มีสัญญาณชัด ใช้แตะ 16:30 ตามค่าเริ่มต้น (ยังไม่พิสูจน์ว่าดีกว่าเวลาอื่น)" + cav


def reasons_text(fuel: str, f: dict, known, notice_msg: str, rnd: str) -> str:
    mname = "MOPS " + ("ดีเซล" if fuel == "B7" else "G95")
    parts = [f"{mname} {f['m1'] + 0.0:+.2f} (Δ1D) {f['m3'] + 0.0:+.2f} (Δ3D) ณ {f['mops_day']:%d/%m}", f"WTI Δ1D {f['w1'] + 0.0:+.2f}"]
    if known is not None:
        parts.append(f"ประกาศกองทุนดีเซลมีผลพรุ่งนี้ {known:+.2f} บาท/ลิตร ({'ลดอุดหนุน' if known > 0 else 'เพิ่มอุดหนุน' if known < 0 else 'ไม่เปลี่ยน'} ; ปี 2026 กองทุนมักถูกปรับเพื่อหักล้างราคาหน้าโรงกลั่น ต้นทุนขายส่งจึงมักไม่ขยับตาม)")
    elif fuel == "B7":
        parts.append(notice_msg)
    else:
        parts.append("ประกาศกองทุนเบนซินยังจับคู่กับ G95 ไม่ได้")
    parts.append(f"ค่าการตลาดเทียบค่ากลาง {(round(f['mm_gap'], 2) + 0.0):+.2f} (EPPO {f['eppo_day']:%d/%m})")
    return " · ".join(parts)


def build_card(fuel: str, rnd: str, now: pd.Timestamp, f: dict, known, notice_msg: str, pred: float, resid: np.ndarray, model: str, profile: dict, retail_now: str, oor: list = None,
               sig: dict = None, sig_note: str = "") -> dict:
    """sig = ความน่าจะเป็นจากโมเดลสัญญาณ Jobber ของวันเป้าหมาย (p_down, p_flat, p_up) หรือ None ; ใช้เป็นคำทายหลักเฉพาะชนิดใน WS_SIGNAL_FUELS"""
    p = probabilities(pred, resid)
    ridge_call = decide(p)[0]
    sig_call = decide(sig)[0] if sig else ""
    use_sig = bool(sig) and fuel in WS_SIGNAL_FUELS
    oor = oor or []
    if use_sig:
        call, conf = decide(sig)
        conf = cap_confidence(conf, [])
    else:
        call, conf = "ไม่ชัด", "ต่ำ"                       # วิธี ridge ไม่ฟันธงทิศอีก (ดู RIDGE_NOTE)
    timing, top = timing_text(profile, call)
    rec = recommend(call, conf, top, fuel)
    target = f["mops_day"].normalize() + pd.Timedelta(days=1)          # วันที่คำทายใช้ (สอดคล้องกับการฝึก : MOPS วัน t → ราคาหน้าคลัง t+1)
    if use_sig:
        head = (f"ต้นทุน{FUEL_TH[fuel]}: " + (f"มีแนวโน้มปรับ{call}" if call != "ไม่ชัด" else "ไม่ชัดเจน")
                + f" · โอกาสลง ≥10 สต. {sig['p_down']:.0%} / นิ่ง {sig['p_flat']:.0%} / ขึ้น ≥10 สต. {sig['p_up']:.0%} (โมเดลสัญญาณ Jobber คืนนี้ ; ผ่านการทดสอบย้อนหลัง ยังไม่ผ่านการทดสอบเดินหน้า)")
    elif p:
        rng = f"{p['lo']:+.2f} ถึง {p['hi']:+.2f}"
        head = (f"ต้นทุน{FUEL_TH[fuel]}: ไม่ฟันธงทิศ (ช่วงที่เป็นไปได้ {rng} บาท/ลิตร)"
                + f" · โอกาสลง ≥10 สต. {p['p_down']:.0%} / นิ่ง {p['p_flat']:.0%} / ขึ้น ≥10 สต. {p['p_up']:.0%} · {RIDGE_NOTE}"
                + (" · ช่วงนี้เป็นการเปลี่ยนสุทธิรวมผลกองทุนที่ประกาศแล้ว" if model == "C" else ""))
    else:
        head = f"ต้นทุน{FUEL_TH[fuel]}: ไม่ชัดเจน (ข้อมูลย้อนหลังไม่พอสำหรับให้ความน่าจะเป็น)"
    q = sig if use_sig else p                             # ความน่าจะเป็นของคำทายหลัก (บันทึกในคอลัมน์ p_*)
    reasons = reasons_text(fuel, f, known, notice_msg, rnd)
    if use_sig:
        reasons += " · คำทายหลักมาจากโมเดลสัญญาณ Jobber (จำนวนผู้ค้าที่ประกาศขึ้น/ลง, MOPS ปิด, ประกาศกองทุน)"
    if f.get("carried"):
        reasons += " · หมายเหตุ: MOPS ล่าสุดในชีทซ้ำค่าเดิม (ยังไม่อัปเดต) จึงใช้ของวันก่อนหน้า"
    if oor:
        reasons += f" · ⚠ สัญญาณ {', '.join(oor)} อยู่นอกช่วงที่โมเดลเคยเห็น จึงจำกัดความเชื่อมั่นเป็นต่ำ"
    text = "\n".join([f"รอบ {rnd} น. · แผนสำหรับ {target:%d/%m/%Y} · ความเชื่อมั่น: {conf}", head, f"เวลาที่ปรับ: {timing} [สถิติวันที่ราคาลงโดยทั่วไป ไม่ได้แยกตามสัญญาณวันนี้]",
                      f"ราคาปลีก: {retail_now} ; ยังไม่มีหลักฐานย้อนหลังเพียงพอที่จะพยากรณ์ (โดยทั่วไปปลีกตามราคาส่งช้ากว่า)", f"เหตุผล: {reasons}", f"คำแนะนำ: {rec}",
                      "(โหมดเงา — ยังไม่ผ่านการทดสอบเดินหน้า ไม่ใช่คำสั่งซื้อ)"])
    return {"card_id": f"{target:%Y-%m-%d} {rnd} {fuel}", "asof": now.strftime("%Y-%m-%d %H:%M"), "round": rnd, "fuel": fuel, "target_day": target.strftime("%Y-%m-%d"),
            "mops_day": f["mops_day"].strftime("%Y-%m-%d"), "m1": round(f["m1"], 3), "m3": round(f["m3"], 3), "w1": round(f["w1"], 3), "w3": round(f["w3"], 3),
            "mm_gap": round(f["mm_gap"], 3), "known_fund": "" if known is None else round(known, 3), "pred": round(pred, 3), "lo": round(p.get("lo", float("nan")), 3) if p else "",
            "hi": round(p.get("hi", float("nan")), 3) if p else "", "p_down": round(q["p_down"], 3) if q else "", "p_flat": round(q["p_flat"], 3) if q else "",
            "p_up": round(q["p_up"], 3) if q else "", "call": call, "confidence": conf, "timing": timing, "retail_now": retail_now, "reasons": reasons,
            "recommendation": rec, "model": "SIG" if use_sig else model, "card_text": text, **{c: "" for c in COLUMNS[OUT_FROM:]},
            "ridge_call": ridge_call, "sig_p_down": round(sig["p_down"], 3) if sig else "", "sig_p_up": round(sig["p_up"], 3) if sig else "", "sig_call": sig_call, "sig_note": sig_note}


# ---------- ผลจริง ----------
HIND_MIN = 15      # ผลถูกเติมภายในกี่นาทีหลังออกการ์ด = ผลทราบแล้วตอนออก (ย้อนหลัง ไม่ใช่การพยากรณ์ล่วงหน้า)


def is_hindcast(row: dict) -> bool:
    asof, filled = to_ts(row.get("asof")), to_ts(row.get("filled_at"))
    if pd.isna(asof) or pd.isna(filled):
        return False
    return filled <= asof + pd.Timedelta(minutes=HIND_MIN)


def fill_outcome(row: dict, eppo: pd.DataFrame):
    """ΔWS จากวันก่อนวันเป้าหมายถึงวันเป้าหมาย (แถว EPPO ไม่ใช่ CARRIED) ; None ถ้ายังไม่มีข้อมูลวันเป้าหมาย"""
    e = eppo[eppo.fuel == row["fuel"]].set_index("day")["ws"]
    tgt = pd.Timestamp(row["target_day"])
    base = tgt - pd.Timedelta(days=1)
    if tgt not in e.index or base not in e.index:
        return None
    d = float(e[tgt] - e[base])
    cls = "ลง" if d <= -UP else "ขึ้น" if d >= UP else "นิ่ง"
    call = row.get("call", "ไม่ชัด")
    right = "" if call == "ไม่ชัด" else int(call == cls)
    return {"outcome_dws": round(d, 3), "outcome_cls": cls, "right": right, "filled_at": datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M")}


def drop_known(cards: list, eppo: pd.DataFrame) -> list:
    """ตัดการ์ดที่ผลของวันเป้าหมายทราบแล้วตอนนี้ (EPPO ของวันนั้นเข้าชีทแล้ว) = ย้อนหลัง ไม่ใช่การพยากรณ์ล่วงหน้า
    (เช่น MOPS วันนี้ยังไม่มา แล้วหันไปใช้ MOPS เมื่อวาน)"""
    kept = []
    for c in cards:
        if fill_outcome({"fuel": c["fuel"], "target_day": c["target_day"], "call": c["call"]}, eppo) is not None:
            print(f"[CARD] ข้าม {c['card_id']}: ผลของ {c['target_day']} ทราบแล้ว (EPPO เข้าชีทแล้ว) จึงไม่ใช่การพยากรณ์ล่วงหน้า")
        else:
            kept.append(c)
    return kept


WRITE_ROUND = "21:30"          # รอบเดียวที่ออกการ์ดใหม่ ; รอบ 11:00 ใช้เติมผลจริงเท่านั้น
NO_EPPO_TARGET_DOW = (5, 6, 0)  # เสาร์ อาทิตย์ จันทร์ : EPPO ไม่ออกไฟล์เสาร์–อาทิตย์ จึงคำนวณ ΔWS ของ 3 วันนี้ไม่ได้ (วันจันทร์ไม่มีราคาวันอาทิตย์ให้เทียบ)


def writable(cards: list, rnd: str) -> list:
    """การ์ดที่ควรบันทึก : เฉพาะรอบ 21:30 และวันเป้าหมายที่วัดผลกับ EPPO ได้
    (พบ 14–16/11/2026 : รอบ 11:00 เขียนการ์ดของ "วันนี้เอง" ช่วงเสาร์–จันทร์ เพราะ drop_known ตัดสินไม่ได้เมื่อไม่มีไฟล์ EPPO วันหยุด และการ์ดเหล่านั้นไม่มีวันได้ผลจริง)"""
    if rnd != WRITE_ROUND:
        if cards:
            print(f"[CARD] รอบ {rnd} ไม่ออกการ์ดใหม่ (เติมผลจริงอย่างเดียว) — ข้าม {len(cards)} ใบ")
        return []
    kept = []
    for c in cards:
        if pd.Timestamp(c["target_day"]).dayofweek in NO_EPPO_TARGET_DOW:
            print(f"[CARD] ข้าม {c['card_id']}: วันเป้าหมาย {c['target_day']} วัดผลกับ EPPO ไม่ได้ (ไม่มีไฟล์ราคาเสาร์–อาทิตย์)")
        else:
            kept.append(c)
    return kept


def summary_lines(rows: list) -> list:
    done = [r for r in rows if str(r.get("filled_at", "")) != ""]
    hind = [r for r in done if is_hindcast(r)]
    d = pd.DataFrame([r for r in done if not is_hindcast(r)])
    note = [f"[CARD] ไม่นับการ์ดย้อนหลัง {len(hind)} ใบ (ผลทราบแล้วตอนออก)"] if hind else []
    if d.empty:
        return note + ["[CARD] ยังไม่มีการ์ดล่วงหน้าที่เติมผลแล้ว"]
    d["right_n"] = pd.to_numeric(d["right"], errors="coerce")
    called = d[d["call"].isin(["ลง", "ขึ้น"])]
    base = d["outcome_cls"].value_counts(normalize=True)
    out = [f"[CARD] เติมผลแล้ว {len(d)} ใบ ({d.card_id.str[:10].nunique()} วัน) ; ฟันธงทิศ {len(called)} ใบ ถูก {int(called.right_n.sum())} ({called.right_n.mean():.0%})" if len(called)
           else f"[CARD] เติมผลแล้ว {len(d)} ใบ ; ยังไม่เคยฟันธงทิศ",
           "   สัดส่วนจริง: " + ", ".join(f"{k} {v:.0%}" for k, v in base.items())]
    for call in ("ลง", "ขึ้น"):
        c = called[called.call == call]
        if len(c):
            out.append(f"   ฟันธง{call}: {len(c)} ใบ ถูก {int(c.right_n.sum())} ; ค่าเฉลี่ย ΔWS จริง {pd.to_numeric(c.outcome_dws).mean():+.3f}")
    return note + out


# ---------- พยากรณ์ราคาปลีก (ทดลอง ดู retail_forecast.py) ----------
RETAIL_COLUMNS = ["card_id", "asof", "round", "fuel", "target_day", "retail_base", "p_down", "p_flat", "p_up", "call", "size_text", "size_med",
                  "n_hist", "dow_scale", "outcome_dretail", "outcome_cls", "right", "filled_at",
                  "sig_p_down", "sig_p_flat", "sig_p_up", "sig_call", "sig_note",       # sig_* = ผลของโมเดลสัญญาณ Jobber
                  "model", "old_p_down", "old_p_flat", "old_p_up", "old_call",
                  "sig_reason",
                  "prev_p_down", "prev_p_flat", "prev_p_up", "prev_call", "sig_version",  # prev_* = โมเดลสัญญาณรุ่นก่อน (คู่ขนาน) ; sig_version = ข้อมูลฝึกถึงวันใด
                  "a2_p_up", "a2_call",                                  # a2_* = เงา A2 ของ G95 ฝั่งขึ้น (3/12/2026 ; retail_forecast.A2_MODEL_FILE)
                  "a2f_p_up", "a2f_call", "a2f_call25"]                  # a2f_* = เงา A2 + ระดับกองทุน ฝึกปี 2026 (retail_forecast.A2F_KEY)
# sig_reason = เหตุผลสั้นจากสัญญาณคืนนั้น (แสดงในข้อความไลน์) ; model = SIG/OLD (คำทายหลักมาจากวิธีใด) ; old_* = วิธีเดิม เก็บไว้เทียบเมื่อ model = SIG
R_OUT_FROM, R_OUT_TO = RETAIL_COLUMNS.index("outcome_dretail"), RETAIL_COLUMNS.index("filled_at")
RETAIL_OUT_LAST = col_letter(R_OUT_TO)          # คอลัมน์สุดท้ายของช่วงผลจริง (R) — คงตำแหน่งเดิม คอลัมน์ sig_* ต่อท้าย
RETAIL_LAST = col_letter(len(RETAIL_COLUMNS) - 1)
SIG_KEYS = ("sig_p_down", "sig_p_flat", "sig_p_up", "sig_call", "sig_note")
PREV_KEYS = ("prev_p_down", "prev_p_flat", "prev_p_up", "prev_call", "sig_version")
A2_KEYS = ("a2_p_up", "a2_call", "a2f_p_up", "a2f_call", "a2f_call25")
# เจ้าของระบบ 30/11/2026 : ใช้โมเดลปลีกที่ฝึกใหม่ (ทางเลือก B) "และเก็บผลเพื่อวิเคราะห์" → คำนวณรุ่นก่อนคู่ขนาน (ไม่แสดงในไลน์) เทียบได้ใน RetailFcLog
SIGNAL_MODEL_PREV_FILE = "retail_signal_model_prev.json"
# เจ้าของระบบอนุมัติ 16/11/2026 : ใช้โมเดลสัญญาณ Jobber เป็นคำทายหลักของราคาปลีก (ทั้งสองชนิด) แทนวิธีเดิม ยังติดป้ายทดลอง
# หลักฐาน (exp_retail_search.py รอบ 2) : Brier และ AUC ดีกว่าวิธีเดิมทั้งสองชนิด ; เกณฑ์ข้อ 3 (ฟันธง >= 5 ครั้ง) ไม่ผ่าน จึงเป็นการตัดสินใจข้ามเกณฑ์โดยเจ้าของระบบ
RETAIL_SIGNAL_PRIMARY = True


def load_signal_tables():
    """ฟีดสัญญาณ Jobber จากชีท (แท็บที่ ingest.py คัดลอกไว้) สำหรับโมเดลปลีกคู่ขนาน ; อ่านไม่ได้/คอลัมน์ไม่ครบ = ตารางว่าง"""
    import urllib.parse
    import signals as S

    def feed(name, need):
        try:
            df = pd.read_csv(f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/gviz/tq?tqx=out:csv&sheet={urllib.parse.quote(name)}")
            df.columns = [str(c).strip() for c in df.columns]
            return df if all(c in df.columns for c in need) else pd.DataFrame()
        except Exception as e:                                         # noqa: BLE001 — โมเดลคู่ขนานต้องไม่ทำให้การ์ดหลักล้ม
            print(f"[RETAIL-FC] โหลดฟีด {name} ไม่สำเร็จ: {e}")
            return pd.DataFrame()

    return S.Tables(headsup=feed(TABS["FEED_HEADSUP"], ("msg_date", "msg_time", "provider", "direction", "scope")),
                    mops_close=feed(TABS["FEED_MOPS_CLOSE"], ("msg_date", "msg_time", "g95_chg", "diesel_chg")),
                    fund=feed(TABS["FEED_FUND_NOTICE"], ("msg_date", "msg_time", "effective_date", "diesel_new")))


def ws_signal(fuel: str, target: pd.Timestamp, rnd: str, now: pd.Timestamp, tables, model) -> tuple:
    """(ความน่าจะเป็น WS จากโมเดลสัญญาณ หรือ None, หมายเหตุ) — ใช้ได้เฉพาะรอบ 21:30 หลังเวลาตัดสัญญาณ และเมื่อฟีดสด"""
    if rnd != "21:30":
        return None, "รอบนี้ไม่คำนวณ (ใช้สัญญาณ 20:30)"
    if now < pd.Timestamp(target).normalize() - pd.Timedelta(days=1) + pd.Timedelta(hours=RF.SIGNAL_HOUR):
        return None, "ยังไม่ถึงเวลาตัดสัญญาณ 20:30"
    try:
        f = RF.signal_forecast(model, tables, fuel, target, fund_asof=now)
    except Exception as e:                                             # noqa: BLE001 — ต้องไม่ทำให้การ์ดล้ม
        return None, f"คำนวณไม่สำเร็จ: {e}"[:120]
    if not f:
        return None, "ไม่มีโมเดลของชนิดนี้ หรือฟีดสัญญาณไม่สด"
    return {k: f[k] for k in ("p_down", "p_flat", "p_up")}, f"โมเดลสัญญาณ WS n={model[fuel]['n']} ถึง {model[fuel]['to']}"


def load_json_model(name: str) -> dict:
    import json
    import os
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), name), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as e:
        print(f"[CARD] โหลดโมเดล {name} ไม่สำเร็จ: {e}")
        return {}


def load_json_file(name: str):
    import json
    import os
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), name), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def signal_shadow(rows: list, rnd: str, now: pd.Timestamp, tables=None, model=None, eppo_d: pd.DataFrame = None, prev=False, a2=False) -> list:
    """เติมคอลัมน์ sig_* ให้แถวพยากรณ์ปลีก (เฉพาะรอบ 21:30 ซึ่งสัญญาณของคืนนี้ออกครบแล้ว) ; ผิดพลาดใด ๆ = เว้นว่างพร้อมเหตุผล"""
    if not rows:
        return rows
    note = ""
    if rnd != "21:30":
        note = "รอบนี้ไม่คำนวณ (ใช้สัญญาณ 20:30)"
    else:
        try:
            if model is None:
                import json
                import os
                with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), RF.SIGNAL_MODEL_FILE), encoding="utf-8") as fh:
                    model = json.load(fh)
            tables = tables if tables is not None else load_signal_tables()
        except Exception as e:                                         # noqa: BLE001
            note = f"โหลดโมเดล/ฟีดไม่สำเร็จ: {e}"[:120]
    if prev is False:
        prev = load_json_file(SIGNAL_MODEL_PREV_FILE)
    a2 = load_json_file(RF.A2_MODEL_FILE) if a2 is False else a2
    for r in rows:
        r.update({k: "" for k in SIG_KEYS + PREV_KEYS + A2_KEYS})
        r["sig_reason"] = ""
        if note:
            r["sig_note"] = note
            continue
        tgt = pd.Timestamp(r["target_day"])
        if now < tgt.normalize() - pd.Timedelta(days=1) + pd.Timedelta(hours=RF.SIGNAL_HOUR):
            r["sig_note"] = "ยังไม่ถึงเวลาตัดสัญญาณ 20:30"
            continue
        try:
            f = RF.signal_forecast(model, tables, r["fuel"], tgt, eppo_d, fund_asof=now)
        except Exception as e:                                         # noqa: BLE001
            f, r["sig_note"] = None, f"คำนวณไม่สำเร็จ: {e}"[:120]
        if f:
            r.update({"sig_p_down": round(f["p_down"], 3), "sig_p_flat": round(f["p_flat"], 3), "sig_p_up": round(f["p_up"], 3), "sig_call": f["call"],
                      "sig_reason": f.get("reason", ""),
                      "sig_note": f"โมเดลสัญญาณ n={model[r['fuel']]['n']} ถึง {model[r['fuel']]['to']}" + (" +กองทุน" if f.get("down_model") == "fund" else ""),
                      "sig_version": str(model[r["fuel"]].get("to", ""))})
            try:
                g = RF.signal_forecast(prev, tables, r["fuel"], tgt, eppo_d, fund_asof=now) if prev else None
            except Exception:                                          # noqa: BLE001
                g = None
            if g:
                r.update({"prev_p_down": round(g["p_down"], 3), "prev_p_flat": round(g["p_flat"], 3), "prev_p_up": round(g["p_up"], 3), "prev_call": g["call"]})
            try:
                h = RF.a2_forecast(a2, tables, r["fuel"], tgt, f["p_down"], fund_asof=now) if a2 and r["fuel"] in RF.A2_FUELS else None
            except Exception:                                          # noqa: BLE001
                h = None
            if h:
                r.update({"a2_p_up": round(h["p_up"], 3), "a2_call": h["call"]})
            try:
                h2 = RF.a2f_forecast(a2, tables, r["fuel"], tgt, f["p_down"], eppo_d, fund_asof=now) if a2 and r["fuel"] in RF.A2_FUELS else None
            except Exception:                                          # noqa: BLE001
                h2 = None
            if h2:
                r.update({"a2f_p_up": round(h2["p_up"], 3), "a2f_call": h2["call"], "a2f_call25": h2["call25"]})
        elif not r["sig_note"]:
            r["sig_note"] = "ไม่มีโมเดลของชนิดนี้ หรือฟีดสัญญาณไม่สด"
    return rows


def promote_signal(rows: list, eppo_d: pd.DataFrame) -> list:
    """ให้โมเดลสัญญาณเป็นคำทายหลักของแถวที่มีผล sig_* : ย้ายวิธีเดิมไป old_* แล้วเขียน p_*/call/ขนาดการปรับ จากโมเดลสัญญาณ (model = SIG)
    แถวที่โมเดลสัญญาณคำนวณไม่ได้ (ฟีดไม่สด/นอกรอบ 21:30) คงวิธีเดิมไว้ (model = OLD) ; ต้องเรียกหลัง signal_shadow"""
    sizes = {}
    for r in rows:
        r.update({"model": "OLD", "old_p_down": "", "old_p_flat": "", "old_p_up": "", "old_call": ""})
        if not RETAIL_SIGNAL_PRIMARY or r.get("sig_call", "") == "" or r.get("sig_p_down", "") == "":
            continue
        if r["fuel"] not in sizes:
            sizes[r["fuel"]] = RF.move_sizes(RF.history(RF.long_history(eppo_d), r["fuel"]))
        sz = sizes[r["fuel"]].get(r["sig_call"]) if r["sig_call"] in ("ลง", "ขึ้น") else None
        r.update({"model": "SIG", "old_p_down": r["p_down"], "old_p_flat": r["p_flat"], "old_p_up": r["p_up"], "old_call": r["call"],
                  "p_down": r["sig_p_down"], "p_flat": r["sig_p_flat"], "p_up": r["sig_p_up"], "call": r["sig_call"],
                  "size_text": RF.size_phrase(sz), "size_med": round(sz["med"], 2) if sz else ""})
    return rows


def retail_rows(cards: list, eppo_d: pd.DataFrame) -> list:
    """แถวพยากรณ์ปลีกต่อการ์ด (ใช้ความน่าจะเป็น WS ของการ์ดเป็นอินพุต) ; ข้ามถ้าประวัติไม่พอ"""
    out = []
    hist = RF.long_history(eppo_d)                    # ประวัติยาว (ไฟล์ EPPO ตั้งแต่ปลายปี 2023 + ชีท) สำหรับความถี่ที่ปลีกตาม WS
    for c in cards:
        if c["p_down"] == "" or c["p_flat"] == "" or c["p_up"] == "":
            continue
        tgt = pd.Timestamp(c["target_day"])
        base = eppo_d[(eppo_d.fuel == c["fuel"]) & (eppo_d.day < tgt)].sort_values("day")
        f = RF.forecast(hist, c["fuel"], {"ลง": float(c["p_down"]), "นิ่ง": float(c["p_flat"]), "ขึ้น": float(c["p_up"])}, tgt,
                        float(base.retail.iloc[-1]) if len(base) else None)
        if f is None:
            continue
        out.append({"card_id": c["card_id"], "asof": c["asof"], "round": c["round"], "fuel": c["fuel"], "target_day": c["target_day"],
                    "retail_base": f["retail_base"], "p_down": round(f["p_down"], 3), "p_flat": round(f["p_flat"], 3), "p_up": round(f["p_up"], 3),
                    "call": f["call"], "size_text": f["size_text"], "size_med": round(f["size_med"], 2) if f["size_med"] != "" else "",
                    "n_hist": f["n_hist"], "dow_scale": f["dow_scale"], **{k: "" for k in RETAIL_COLUMNS[R_OUT_FROM:]}})
    return out


def retail_text(r: dict) -> str:
    fuel = FUEL_TH[r["fuel"]]
    p = f"ลง {float(r['p_down']):.0%} / นิ่ง {float(r['p_flat']):.0%} / ขึ้น {float(r['p_up']):.0%}"
    base = f" (ปลีกล่าสุดใน EPPO {float(r['retail_base']):.2f})" if r["retail_base"] != "" else ""
    return f"ปลีก{fuel} {r['target_day']}: {r['call']} · {p}{base} {r['size_text']} [ทดลอง]".strip()


def write_retail_log(tok, rows: list, eppo_d: pd.DataFrame):
    tab = TABS["RETAIL_FC"]
    if ensure_tab(tok, SHEET_ID, tab):
        sheets_update(tok, SHEET_ID, f"{tab}!A1", [RETAIL_COLUMNS])
        print(f"[RETAIL-FC] created tab {tab}")
    values = sheets_get(tok, SHEET_ID, f"{tab}!A1:{RETAIL_LAST}20000")
    head = values[0] if values else RETAIL_COLUMNS
    if values and len(head) < len(RETAIL_COLUMNS) and list(head) == RETAIL_COLUMNS[:len(head)]:      # แท็บเดิมยังไม่มีคอลัมน์ sig_* / model / old_* → ต่อหัวตาราง
        sheets_update(tok, SHEET_ID, f"{tab}!A1", [RETAIL_COLUMNS])
        head = RETAIL_COLUMNS
    have_rows = [dict(zip(head, r + [""] * (len(head) - len(r)))) for r in values[1:]]
    have = {str(r.get("card_id", "")) for r in have_rows}
    add = [r for r in rows if r["card_id"] not in have]
    if add:
        sheets_append(tok, SHEET_ID, f"{tab}!A1:{RETAIL_LAST}1", [[r[k] for k in RETAIL_COLUMNS] for r in add])
        have_rows += add
        try:                                                 # คอลัมน์ต่อท้าย (prev_p_* , a2_p_up , a2f_p_up) แสดงเป็นวันที่ 1899-12-30 (4/12/2026) — ตั้งรูปแบบตัวเลข
            for a_, b_ in (("prev_p_down", "prev_p_up"), ("a2_p_up", "a2_p_up"), ("a2f_p_up", "a2f_p_up")):
                set_number_format(tok, SHEET_ID, tab, RETAIL_COLUMNS.index(a_), RETAIL_COLUMNS.index(b_) + 1)
        except Exception as e:                                # noqa: BLE001
            print(f"[RETAIL-FC] ตั้งรูปแบบคอลัมน์ไม่สำเร็จ: {e}")
    print(f"[RETAIL-FC] new rows: +{len(add)}")
    filled = 0
    wb = SheetBatch(tok, SHEET_ID)
    for i, r in enumerate(have_rows):
        if str(r.get("filled_at", "")) == "" and str(r.get("target_day", "")):
            tgt = to_ts(r["target_day"])
            res = RF.outcome(eppo_d, r["fuel"], tgt)
            if res:
                d, cls = res
                call = r.get("call", "")
                right = "" if call in ("", "ไม่ชัด") else int(call == cls)
                upd = {"outcome_dretail": d, "outcome_cls": cls, "right": right, "filled_at": datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M")}
                wb.update(f"{tab}!{col_letter(R_OUT_FROM)}{i + 2}:{RETAIL_OUT_LAST}{i + 2}", [[upd[c] for c in RETAIL_COLUMNS[R_OUT_FROM:R_OUT_TO + 1]]])
                have_rows[i].update(upd)
                filled += 1
    wb.flush()
    print(f"[RETAIL-FC] outcomes filled: {filled}")
    done = [r for r in have_rows if str(r.get("filled_at", "")) != "" and str(r.get("right", "")) != ""]
    if done:
        ok = sum(int(float(r["right"])) for r in done)
        print(f"[RETAIL-FC] เติมผลแล้ว {len(done)} ใบที่ฟันธง ถูก {ok} ({ok / len(done):.0%})")


# ---------- ชีท ----------
def retail_now_text(values: list, fuel: str) -> str:
    h = [str(x).strip() for x in values[0]] if values else []
    if not h or "product" not in h:
        return "ไม่มีข้อมูล RetailLog"
    ix = {c: h.index(c) for c in ("last_seen_at", "product", "price")}
    best = None
    for r in values[1:]:
        if len(r) > ix["price"] and str(r[ix["product"]]).strip() == RETAIL_NAME[fuel]:
            best = r
    if not best:
        return "ไม่มีข้อมูล RetailLog"
    seen = to_ts(best[ix["last_seen_at"]])
    return f"ปตท. {float(best[ix['price']]):.2f} บาท/ลิตร (ตรวจล่าสุด {seen:%d/%m %H:%M})" if not pd.isna(seen) else f"ปตท. {float(best[ix['price']]):.2f} บาท/ลิตร"


# การ์ดรอบ 21:30 ต้องออกหลังสัญญาณ 20:30 ครบ (รวมประกาศกองทุนที่มักออก ~19:18–21:14) — เจ้าของระบบพบ 3/12/2026 :
#   cron 11:00 ของ GitHub เลื่อนไปรัน 19:33 น. 2/12 แล้วถูกนับเป็นรอบ 21:30 → ออกการ์ดก่อนสัญญาณ (โมเดลสัญญาณใช้ไม่ได้ ตกไปใช้วิธีเดิม)
#   และรอบ 21:30 จริงถูกกันซ้ำด้วย card_id จึงไม่ได้คำนวณใหม่
EARLIEST_2130 = "21:00"


def pick_round(now: pd.Timestamp) -> str:
    return "21:30" if now.strftime("%H:%M") >= EARLIEST_2130 else "11:00"


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    now = pd.Timestamp(datetime.now(ZoneInfo(TZ_NAME)).replace(tzinfo=None))
    dry = "--dry" in argv
    rnd = next((a for a in argv if a in ROUNDS), pick_round(now))
    if rnd == "21:30" and pick_round(now) != "21:30" and "--force" not in argv:
        print(f"[CARD] ขอรอบ 21:30 แต่ตอนนี้ {now:%H:%M} ยังก่อน {EARLIEST_2130} (สัญญาณ 20:30/ประกาศกองทุนอาจยังไม่ครบ) — รันเป็นรอบ 11:00 (เติมผลจริงเท่านั้น)")
        rnd = "11:00"
    tok = get_token()
    mops, wti = mops_daily(sheets_get(tok, SHEET_ID, "Entry_MOPS!A1:F6000")), wti_daily(sheets_get(tok, SHEET_ID, "Entry_WTI!A1:H6000"))
    eppo_vals = sheets_get(tok, SHEET_ID, "Entry_Eppo!A1:S6000")
    eppo = eppo_components(eppo_vals)
    eppo_d = eppo_daily(eppo_vals)                    # มีราคาปลีก ใช้พยากรณ์/ทวนสอบปลีก
    notices = load_notices_full(sheets_get(tok, SHEET_ID, "Entry_FundNotice!A1:H3000"))
    ds = build_dataset(mops, wti, eppo)
    prices = build_frame(sheets_get(tok, OILBOT_SHEET_ID, "PriceLog!A1:Q200000")).reset_index(drop=True)
    retail_vals = sheets_get(tok, SHEET_ID, f"{TABS['RETAIL_LOG']}!A1:G5000")
    days = pd.date_range(prices.effective.max().normalize() - pd.Timedelta(days=50), prices.effective.max().normalize(), freq="D")
    profile_cache = {}
    cards = []
    sig_tables = load_signal_tables() if rnd == "21:30" else None      # ฟีดสัญญาณ Jobber (ใช้ทั้งโมเดล WS และโมเดลปลีกคู่ขนาน)
    ws_model = load_json_model(RF.WS_SIGNAL_MODEL_FILE)
    for fuel in ("B7", "G95"):
        f = current_features(mops, wti, eppo, fuel)
        if f is None:
            print(f"[CARD] {fuel}: ข้อมูลไม่พอสำหรับสร้างการ์ด")
            continue
        target = f["mops_day"].normalize() + pd.Timedelta(days=1)
        known = known_fund_change(notices, fuel, target)
        # รอบ 21:30 : ประกาศของพรุ่งนี้ออกครบแล้ว (ถึง ~21:15) ไม่มีประกาศ = กองทุนไม่เปลี่ยน ; รอบ 16:00 : ยังไม่ทราบ
        if known is None and fuel == "B7" and rnd == "21:30":
            known, notice_msg = 0.0, "ไม่มีประกาศกองทุนดีเซลที่มีผลพรุ่งนี้ (ถือว่าไม่เปลี่ยน)"
        else:
            notice_msg = "ประกาศกองทุนดีเซลของพรุ่งนี้ยังไม่ออก (ปกติออก ~19:18–21:14)"
        pred, resid, model = fit_predict(ds, fuel, f, known)
        profile = profile_cache.setdefault(fuel, change_time_profile(prices, fuel, days))
        sig, sig_note = ws_signal(fuel, target, rnd, now, sig_tables, ws_model)
        cards.append(build_card(fuel, rnd, now, f, known, notice_msg, pred, resid, model, profile, retail_now_text(retail_vals, fuel), out_of_range(ds, fuel, f),
                                sig=sig, sig_note=sig_note))
    cards = writable(drop_known(cards, eppo), rnd)
    for c in cards:
        print(c["card_text"])
        print("-" * 60)
    rrows = promote_signal(signal_shadow(retail_rows(cards, eppo_d), rnd, now, tables=sig_tables, eppo_d=eppo_d), eppo_d)
    for r in rrows:
        print(retail_text(r))
        if r["model"] == "SIG":
            print(f"   [หลัก = โมเดลสัญญาณ ; คู่ขนาน] วิธีเดิม: {r['old_call']} ลง {r['old_p_down']} / ขึ้น {r['old_p_up']}")
        else:
            print(f"   [หลัก = วิธีเดิม] โมเดลสัญญาณใช้ไม่ได้: {r.get('sig_note')}")
    if dry:
        print("[CARD] --dry : ไม่เขียนชีท")
        return
    tab = TABS["FORECAST_CARD"]
    if ensure_tab(tok, SHEET_ID, tab):
        sheets_update(tok, SHEET_ID, f"{tab}!A1", [COLUMNS])
        print(f"[CARD] created tab {tab}")
    values = sheets_get(tok, SHEET_ID, f"{tab}!A1:{LAST_COL}20000")
    head = values[0] if values else COLUMNS
    if values and len(head) < len(COLUMNS) and list(head) == COLUMNS[:len(head)]:        # แท็บเดิมยังไม่มีคอลัมน์ต่อท้าย → ต่อหัวตาราง
        sheets_update(tok, SHEET_ID, f"{tab}!A1", [COLUMNS])
        head = COLUMNS
    rows = [dict(zip(head, r + [""] * (len(head) - len(r)))) for r in values[1:]]
    have = {str(r.get("card_id", "")) for r in rows}
    add = [c for c in cards if c["card_id"] not in have]
    if add:
        sheets_append(tok, SHEET_ID, f"{tab}!A1:{LAST_COL}1", [[c[k] for k in COLUMNS] for c in add])
        rows += add
        try:                                                 # ชีทเคยแสดง sig_p_* เป็นวันเวลา (0.348 → 1899-12-30 8:21) — ตั้งรูปแบบตัวเลขให้ชัด
            set_number_format(tok, SHEET_ID, tab, COLUMNS.index("sig_p_down"), COLUMNS.index("sig_p_up") + 1)
        except Exception as e:                                # noqa: BLE001 — รูปแบบการแสดงผลล้มเหลวต้องไม่กระทบการ์ด
            print(f"[CARD] ตั้งรูปแบบคอลัมน์ไม่สำเร็จ: {e}")
    print(f"[CARD] new cards: +{len(add)}")
    filled = 0
    wb = SheetBatch(tok, SHEET_ID)
    for i, r in enumerate(rows):
        if str(r.get("filled_at", "")) == "" and str(r.get("target_day", "")):
            res = fill_outcome({**r, "target_day": str(to_ts(r["target_day"]).date())}, eppo)
            if res:
                rows[i].update(res)
                wb.update(f"{tab}!{col_letter(OUT_FROM)}{i + 2}:{col_letter(OUT_TO)}{i + 2}", [[res.get(c, "") for c in COLUMNS[OUT_FROM:OUT_TO + 1]]])
                filled += 1
    wb.flush()
    print(f"[CARD] outcomes filled: {filled}")
    for line in summary_lines(rows):
        print(line)
    write_retail_log(tok, rrows, eppo_d)


if __name__ == "__main__":
    main()
