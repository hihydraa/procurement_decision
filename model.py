"""
โมเดลความน่าจะเป็นของ "ราคาขึ้น/ลงข้ามคืน" + กฎแปลงเป็นคำแนะนำ

ออกแบบให้อธิบายได้: โลจิสติกส์เล็ก ๆ ที่มีไม่กี่ฟีเจอร์ (ดู FEATURES) สัมประสิทธิ์เก็บใน model_params.json
ที่ fit_model.py สร้างจากข้อมูลย้อนหลังและวัดแบบ walk-forward — ไม่ใช้ไลบรารีเพิ่ม (numpy ล้วน)
"""
import hashlib
import json
import os

import numpy as np

FEATURES = ["trend", "trend_missing", "up_n", "dn_n", "close_last", "close_sign", "close_3", "fund_next"]
CLIPS = {"trend": (-4.0, 4.0), "up_n": (0, 4), "dn_n": (0, 4), "close_last": (-8.0, 8.0), "close_3": (-15.0, 15.0), "fund_next": (-3.0, 3.0)}
RISE_THB = 0.20      # ขยับเกินนี้ (บาท/ลิตร) ถึงนับว่า "ขึ้น/ลง" จริง
PARAMS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "model_params.json")


def vectorize(f: dict) -> np.ndarray:
    def val(k, default=0.0):
        v = f.get(k)
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return default
        lo, hi = CLIPS.get(k, (-np.inf, np.inf))
        return float(min(max(v, lo), hi))

    trend_missing = 1.0 if (f.get("trend") is None or (isinstance(f.get("trend"), float) and np.isnan(f.get("trend")))) else 0.0
    cl = val("close_last")
    close_sign = 0.0 if abs(cl) < 0.3 else (1.0 if cl > 0 else -1.0)      # ทิศทาง MOPS ปิดล่าสุด (ไม่สนขนาด)
    return np.array([val("trend"), trend_missing, val("up_n"), val("dn_n"), cl, close_sign, val("close_3"), val("fund_next")], dtype=float)


def close_stale(f: dict) -> bool:
    """MOPS ปิดล่าสุดค้าง (ไม่มีค่า หรือเก่ากว่า STALE_CLOSE_H ชม.) ณ เวลาที่สร้างฟีเจอร์"""
    age = f.get("close_age_h")
    return age is None or (isinstance(age, float) and np.isnan(age)) or float(age) > STALE_CLOSE_H


def vectorize_stale(f: dict) -> np.ndarray:
    """ชุด v1s : ชุดเดิม + [stale, close_last × stale] ให้โมเดลเรียนเองว่าควรเชื่อ MOPS ที่ค้างแค่ไหน (exp_weekend.py)"""
    x = vectorize(f)
    s = float(close_stale(f))
    return np.concatenate([x, [s, x[FEATURES.index("close_last")] * s]])


# ---------- ฟีเจอร์ชุด v2 (โมเดลแนวโน้ม 24 ชม.) : ชุดเดิม 8 ตัว + ราคาที่รู้ ณ เวลาตัดสินใจ (ดู signals.build_features_v2, exp_model_search.py) ----------
FEATURES_V2 = FEATURES + ["pend", "pend_pos", "pend_neg", "pend_up_n", "pend_dn_n", "mom1", "mom3", "intra",
                          "close_5", "close_10", "mom5", "mom10", "disp", "dow_mon", "dow_fri", "dow_sat", "dow_sun"]
CLIPS_V2 = {"pend": (-3.0, 3.0), "pend_up_n": (0, 8), "pend_dn_n": (0, 8), "mom1": (-3.0, 3.0), "mom3": (-5.0, 5.0), "intra": (-2.0, 2.0),
            "close_5": (-25.0, 25.0), "close_10": (-40.0, 40.0), "mom5": (-6.0, 6.0), "mom10": (-8.0, 8.0), "disp": (0.0, 3.0)}


def vectorize_stale_pend(f: dict) -> np.ndarray:
    """ชุด v1sp : v1s + ราคาที่ผู้ค้าประกาศล่วงหน้า (pend , pend_up_n , pend_dn_n ตัดเหมือน v2) — exp_b7_pend.py ; ต้องใช้ฟีเจอร์จาก build_features_v2"""
    def val(k):
        v = f.get(k)
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return 0.0
        lo, hi = CLIPS_V2[k]
        return float(min(max(float(v), lo), hi))
    return np.concatenate([vectorize_stale(f), [val("pend"), val("pend_up_n"), val("pend_dn_n")]])


def vectorize_v2(f: dict) -> np.ndarray:
    def val(k):
        v = f.get(k)
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return 0.0
        lo, hi = CLIPS_V2[k]
        return float(min(max(float(v), lo), hi))

    pend = val("pend")
    dow = f.get("dow")
    return np.concatenate([vectorize(f), [pend, max(pend, 0.0), min(pend, 0.0), val("pend_up_n"), val("pend_dn_n"), val("mom1"), val("mom3"), val("intra"),
                                          val("close_5"), val("close_10"), val("mom5"), val("mom10"), val("disp"),
                                          float(dow == 0), float(dow == 4), float(dow == 5), float(dow == 6)]])


def fit_logistic(X: np.ndarray, y: np.ndarray, l2: float = 2.0, iters: int = 60):
    """ridge logistic regression (Newton) — คืน (w, b, mu, sd) โดย standardize ฟีเจอร์ที่ไม่ใช่ binary"""
    mu, sd = X.mean(axis=0), X.std(axis=0)
    sd[sd < 1e-9] = 1.0
    Z = (X - mu) / sd
    A = np.column_stack([Z, np.ones(len(Z))])
    w = np.zeros(A.shape[1])
    R = np.eye(A.shape[1]) * l2
    R[-1, -1] = 0.0
    for _ in range(iters):
        p = 1.0 / (1.0 + np.exp(-np.clip(A @ w, -30, 30)))
        g = A.T @ (p - y) + R @ w
        H = A.T @ (A * (p * (1 - p))[:, None]) + R + 1e-6 * np.eye(A.shape[1])
        step = np.linalg.solve(H, g)
        w -= step
        if np.abs(step).max() < 1e-7:
            break
    return {"w": w[:-1].tolist(), "b": float(w[-1]), "mu": mu.tolist(), "sd": sd.tolist()}


def predict_proba(m: dict, X: np.ndarray) -> np.ndarray:
    Z = (np.atleast_2d(X) - np.array(m["mu"])) / np.array(m["sd"])
    return 1.0 / (1.0 + np.exp(-np.clip(Z @ np.array(m["w"]) + m["b"], -30, 30)))


def model_version(params) -> str:
    """รหัสเวอร์ชันโมเดล = วันที่ฝึก + แฮชสัมประสิทธิ์ (เปลี่ยนเมื่อโมเดลเปลี่ยนจริง) — บันทึกคู่กับคำแนะนำเพื่อไม่ให้ผลทดสอบปนข้ามเวอร์ชัน"""
    if not params:
        return ""
    h = hashlib.sha1(json.dumps(params.get("models", {}), sort_keys=True).encode("utf-8")).hexdigest()[:7]
    return f"{params.get('trained_at', '?')}-{h}"


def outlook_version(params) -> str:
    """รหัสเวอร์ชันของโมเดลแนวโน้ม (บันทึกคู่กับ OutlookLog) : รหัสโมเดลหลัก + แฮชของโมเดลแนวโน้มและชุดฟีเจอร์ — เปลี่ยนเมื่อโมเดลแนวโน้มตัวใดเปลี่ยน"""
    if not params:
        return ""
    o = params.get("outlook") or {}
    h = hashlib.sha1(json.dumps({"m": o.get("models", {}), "f": o.get("feature_set", {})}, sort_keys=True).encode("utf-8")).hexdigest()[:5]
    return f"{model_version(params)}+o{h}"


def load_params(path: str = PARAMS_PATH):
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


# ------------------------------------------------------------------ คำแนะนำ
ACTIONS = {
    "URGENT": ("เร่งซื้อ", "success"),
    "GRADUAL": ("ทยอยซื้อ", "warning"),
    "NORMAL": ("ซื้อปกติ", "primary"),
    "WAIT": ("ชะลอการซื้อ", "danger"),
    "NO_DATA": ("ข้อมูลไม่พอ", "secondary"),
}
DEFAULT_THRESHOLDS = {"urgent": 0.45, "gradual": 0.30, "wait_fall": 0.35, "wait_max_rise": 0.20}


def choose_action(p_rise: float, p_fall: float, th: dict = None) -> str:
    th = th or DEFAULT_THRESHOLDS
    if p_rise >= th["urgent"]:
        return "URGENT"
    if p_rise >= th["gradual"]:
        return "GRADUAL"
    if p_fall >= th["wait_fall"] and p_rise <= th["wait_max_rise"]:
        return "WAIT"
    return "NORMAL"


def tune_thresholds(p_rise, p_fall, gain_buy_now):
    """เลือกเกณฑ์ที่ให้ผลรวมกำไรสูงสุดบนชุดจูน
    gain_buy_now = ราคาพรุ่งนี้ - ราคาวันนี้ (บาท/ลิตร): ถ้าเร่งซื้อวันนี้ได้ประโยชน์เท่ากับค่านี้ (ติดลบถ้าราคาลงจริง)
    ถ้าชะลอ (ซื้อพรุ่งนี้) ได้ประโยชน์ = -gain_buy_now ; ทยอยซื้อ = ครึ่งหนึ่งของเร่งซื้อ ; ซื้อปกติ = 0"""
    best, best_u = dict(DEFAULT_THRESHOLDS), -np.inf
    for urgent in (0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60):
        for gradual in (0.15, 0.20, 0.25, 0.30, 0.35, 0.40):
            if gradual >= urgent:
                continue
            for wait_fall in (0.15, 0.20, 0.25, 0.30, 0.35, 0.40, 0.50):
                for wait_max in (0.10, 0.15, 0.20, 0.25, 0.30):
                    th = {"urgent": urgent, "gradual": gradual, "wait_fall": wait_fall, "wait_max_rise": wait_max}
                    u = 0.0
                    for pr, pf, g in zip(p_rise, p_fall, gain_buy_now):
                        a = choose_action(pr, pf, th)
                        u += g if a == "URGENT" else 0.5 * g if a == "GRADUAL" else -g if a == "WAIT" else 0.0
                    if u > best_u:
                        best, best_u = th, u
    return best, best_u


def utility(action: str, gain_buy_now: float) -> float:
    return gain_buy_now if action == "URGENT" else 0.5 * gain_buy_now if action == "GRADUAL" else -gain_buy_now if action == "WAIT" else 0.0


# ------------------------------------------------------------------ แนวโน้มราคา 24/48 ชม. (ข้อความกลาง ไม่ผูกกับเวลาออกรถของแต่ละสาขา)
OUTLOOK_REF_HOUR = 20.5            # ประเมิน ณ 20:30 (หลังประกาศกองทุน + MOPS ปิด) — ช่วงที่ backtest แม่นที่สุด
OUTLOOK_REF_PM = 15.5              # รอบบ่าย 15:30 — ใช้ช่วง 15:30–20:30 เพราะสัญญาณของวันนี้แม่นกว่าข้อมูลเมื่อคืน (AUC 0.66–0.68 เทียบ 0.55–0.58 บนเป้าหมายเดียวกัน)
OUTLOOK_HORIZONS = (24, 48)
# ช่วงเวลาของวันพรุ่งนี้ (ชม. หลังจุดอ้างอิง 20:30) : 16 = 12:30 , 20 = 16:30 — ใช้บอก "ควรซื้อช่วงไหน" ในข้อความไลน์ (ดู exp_next_day_profile.py)
# ฝึกด้วยชุดฟีเจอร์ v2 (ต้องมีฟีดราคาสด) ; แสดงเฉพาะทิศที่ผล walk-forward ผ่าน PROFILE_MIN_RIGHT / PROFILE_MAX_WRONG / PROFILE_MIN_N
OUTLOOK_PROFILE_HOURS = (16, 20)
PROFILE_MIN_RIGHT, PROFILE_MAX_WRONG, PROFILE_MIN_N = 0.60, 0.12, 40
# โมเดลแนวโน้มที่ใช้ฟีเจอร์ชุด v2 : เฉพาะ key ที่ผ่านทั้งเกณฑ์ของการทดลอง (exp_model_search.py) และประตูตรวจของ retrain (ระดับคำทายไม่แย่ลง)
# ผล 2026-11-12 : G95_H24 ผ่าน ; B7_H24, B7_P_H24, G95_P_H24 AUC ดีขึ้นแต่ระดับ "ขึ้นแรง/ขึ้น" แม่นน้อยลง จึงยังไม่ใช้ ; 48 ชม. ไม่ดีขึ้น
OUTLOOK_V2_KEYS = ("G95_H24",)
# ชุดฟีเจอร์ v1s = ชุดเดิม 8 ตัว + stale (MOPS ปิดล่าสุดเก่ากว่า STALE_CLOSE_H ชม. ณ เวลาตัดสินใจ : เสาร์–อาทิตย์/วันหยุดสิงคโปร์) + close_last × stale
# ผล exp_weekend.py (17/11/2026) : B7_H24 วันค้างผิดทิศ 20% เทียบวันสด 8% ; v1s AUC 0.760 → 0.793 ; เจ้าของระบบอนุมัติ 17/11/2026 (ติดป้าย "ทดลอง" + บันทึกโมเดลเดิมคู่ขนาน)
OUTLOOK_STALE_KEYS = ("B7_H24",)
# ชุด v1sp = v1s + ราคาประกาศล่วงหน้า : exp_b7_pend.py (3/12/2026 ; หลังแก้ pend PR #111) B7_H24 AUC 0.802 → 0.820 , ถูก 69% → 72% ,
# ผิดทิศ 11% → 9% ; เจ้าของระบบอนุมัติ 3/12/2026 — โมเดล v1s เดิมทายคู่ขนาน (OutlookLog old_*) ; มีก่อน OUTLOOK_STALE_KEYS
OUTLOOK_STALE_PEND_KEYS = ("B7_H24",)
STALE_CLOSE_H = 12.0      # ใช้กับรอบ 20:30 เท่านั้น (วันปกติ MOPS ปิดออก ~18:00–19:30 → อายุ 1–2 ชม.)
OUTLOOK_SMALL, OUTLOOK_BIG = 0.10, 0.40   # บาท/ลิตร: ขยับ >= SMALL นับเป็นขึ้น/ลง ; >= BIG นับเป็น "แรง"
OUTLOOK_MIN_P = 0.50               # โอกาสขั้นต่ำที่จะทายว่าขึ้น/ลง (ต่ำกว่านี้ = ยังไม่ชัดเจน ไม่ฝืนทาย)
OUTLOOK_STRONG_P = 0.30            # โอกาสขยับ >= BIG ขั้นต่ำที่จะเรียก "แรง"
OUTLOOK_TIERS = {"UP_STRONG": "ขึ้นแรง", "UP": "ขึ้น", "UNCLEAR": "ยังไม่ชัดเจน", "DOWN": "ลง", "DOWN_STRONG": "ลงแรง"}


def classify_outlook(p10_rise: float, p10_fall: float, p40_rise: float, p40_fall: float) -> str:
    if p10_rise >= OUTLOOK_MIN_P and p10_rise > p10_fall:
        return "UP_STRONG" if p40_rise >= OUTLOOK_STRONG_P else "UP"
    if p10_fall >= OUTLOOK_MIN_P and p10_fall > p10_rise:
        return "DOWN_STRONG" if p40_fall >= OUTLOOK_STRONG_P else "DOWN"
    return "UNCLEAR"


def outlook_grade(st: dict) -> str:
    """ความเชื่อมั่นจากผล walk-forward ของระดับคำแนะนำนั้น: สูง / กลาง / ต่ำ
    สูง = ถูกทิศ >= 60% ผิดทิศ <= 13% และมี >= 40 ครั้ง ; กลาง = ถูกทิศ >= 50% ผิดทิศ <= 15% และมี >= 15 ครั้ง ; ที่เหลือ = ต่ำ
    ความนิ่ง: ถ้าครึ่งแรก/ครึ่งหลังของช่วงทดสอบถูกทิศต่างกันเกิน 10 จุด ลดลงหนึ่งระดับ ; ถ้าครึ่งใดครึ่งหนึ่งมีคำแนะนำระดับนี้ < 8 ครั้ง
    (พิสูจน์ความนิ่งไม่ได้) ไม่ให้เกินระดับกลาง"""
    n, right, wrong = st.get("n", 0), st.get("right10"), st.get("wrong10")
    if not n or right is None or wrong is None:
        return "ต่ำ"
    if right >= 0.60 and wrong <= 0.13 and n >= 40:
        g = 2
    elif right >= 0.50 and wrong <= 0.15 and n >= 15:
        g = 1
    else:
        g = 0
    h1, h2 = st.get("right_h1"), st.get("right_h2")
    if g == 2 and (h1 is None or h2 is None):
        g = 1
    elif g and h1 is not None and h2 is not None and abs(h1 - h2) > 0.10:
        g -= 1
    return ["ต่ำ", "กลาง", "สูง"][g]
