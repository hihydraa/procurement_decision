"""
ข้อมูลตลาดประกอบคำทายในการ์ด forecast (เจ้าของระบบ 3/12/2026 : "เพิ่มการรับรู้ให้เจ้าหน้าที่จัดซื้อ ใช้ข้อมูล/สถิติ และระบุเหตุผล")

แยกจาก "เหตุผลของคำทาย" (engine._reason_lines : ปัจจัยที่โมเดลใช้จริง เรียงตามแรงที่ดัน) — ส่วนนี้คือข้อเท็จจริงของตลาดที่จัดซื้อควรรู้
บางตัวไม่ได้อยู่ในโมเดล (WTI/Brent , ค่าการตลาด) จึงติดป้าย "ข้อมูลประกอบ" เสมอ ไม่ใช้เป็นคำแนะนำซื้อ/ชะลอ
   MOPS ปิด 2 ครั้งล่าสุด (USD/bbl)            : ต้นทางของราคาหน้าโรงกลั่น → ราคา Jobber คืนนี้–พรุ่งนี้
   WTI / Brent 2 คืนล่าสุด (%)                : มีผลกับราคา Jobber ราว 2 วัน ผ่าน MOPS (exp_crude2.py / exp_crude_intraday.py)
   ประกาศกองทุนล่าสุด (บาท/ลิตร)              : ชดเชย (−) / เก็บเข้า (+) ; เปลี่ยนขึ้น = ดันราคาขึ้น
   ค่าการตลาด EPPO เทียบค่ากลาง 30 วัน (บาท/ลิตร) : ต่ำกว่าค่ากลาง = มีแรงกดดันให้ปลีกขึ้น (ตั้งแต่ พ.ค. 2026 ถูกตรึงเกือบคงที่ ; exp_retail_mm.py)
ผิดพลาด/ไม่มีข้อมูลส่วนใด = ไม่แสดงบรรทัดนั้น
"""
import numpy as np
import pandas as pd

FUND_KEY = {"B7": "diesel", "G95": "benzene"}
FUND_NAME = {"B7": "ดีเซล", "G95": "เบนซิน"}
MOPS_COL = {"B7": "diesel_chg", "G95": "g95_chg"}
EPPO_ALIAS = {"B7": "h-diesel", "G95": "gasohol95 e10"}
MM_LOW, MM_FLAT = 0.10, 0.05


def _num(v):
    try:
        v = float(v)
        return None if np.isnan(v) else v
    except (TypeError, ValueError):
        return None


def mops_line(mops: pd.DataFrame, fuel: str, asof) -> str | None:
    if mops is None or mops.empty or MOPS_COL[fuel] not in mops.columns:
        return None
    m = mops[mops.ts <= pd.Timestamp(asof)].copy()
    m["d"] = pd.to_datetime(m.mops_date, errors="coerce")
    m = m.dropna(subset=["d"]).drop_duplicates("d", keep="last").sort_values("d")
    vals = [(r.d, _num(getattr(r, MOPS_COL[fuel]))) for r in m.tail(2).itertuples()]
    vals = [(d, v) for d, v in vals if v is not None]
    if not vals:
        return None
    s = " · ".join(f"{d:%d/%m} {v:+.2f}" for d, v in reversed(vals))
    last = vals[-1][1]
    return f"MOPS ปิด {s} USD/bbl → ต้นทุน{'ขึ้น' if last > 0 else 'ลง' if last < 0 else 'ทรงตัว'}"


def crude_line(daily: dict, day, crudelog: pd.DataFrame = None) -> str | None:
    """2 คืนล่าสุดที่รู้แล้ว ณ วัน day : ใช้ CrudeLog (ตัวเลขเปลี่ยนจากกลุ่มไลน์ = ตลาดรายงาน ไม่เพี้ยนวันเปลี่ยนสัญญา) ก่อน ;
    ไม่มีจึงใช้ราคาปิดรายวันจาก Yahoo (daily = {"w": WTI , "b": Brent} index = วันซื้อขายสหรัฐ ; วันเปลี่ยนสัญญาอาจเพี้ยน)"""
    d = pd.Timestamp(day).normalize()
    if crudelog is not None and not crudelog.empty and "mops_date" in crudelog.columns:
        c = crudelog.copy()
        c["sd"] = pd.to_datetime(c.mops_date, errors="coerce")
        c = c[(c.sd <= d - pd.Timedelta(days=1)) & (c.sd >= d - pd.Timedelta(days=6))].dropna(subset=["sd"])
        c = c.drop_duplicates("sd", keep="last").sort_values("sd").tail(2)
        parts = []
        for col, name in (("nymex_chg", "WTI"), ("brent_chg", "Brent")):
            vals = [(r.sd, _num(r[col])) for _, r in c.iterrows() if _num(r[col]) is not None]
            if vals:
                parts.append(f"{name} " + " · ".join(f"{i:%d/%m} {v:+.2f}" for i, v in reversed(vals)))
        if parts:
            return " | ".join(parts) + " USD/bbl (มักเห็นผลในราคาไทยราว 2 วัน)"
    if not daily:
        return None
    parts = []
    for k, name in (("w", "WTI"), ("b", "Brent")):
        s = daily.get(k)
        if s is None or len(s) < 3:
            continue
        s = s[s.index <= d - pd.Timedelta(days=1)]
        if len(s) < 3 or (d - s.index[-1]).days > 6:
            continue
        ch = (s.pct_change() * 100).iloc[-2:]
        parts.append(f"{name} " + " · ".join(f"{i:%d/%m} {v:+.1f}%" for i, v in reversed(list(ch.items()))))
    if not parts:
        return None
    return " | ".join(parts) + " (มักเห็นผลในราคาไทยราว 2 วัน)"


def fund_line(fund: pd.DataFrame, fuel: str, asof) -> str | None:
    if fund is None or fund.empty:
        return None
    f = fund[fund.ts <= pd.Timestamp(asof)].sort_values("ts")
    key = FUND_KEY[fuel]
    f = f[f[f"{key}_new"].notna()]
    if f.empty:
        return None
    r = f.iloc[-1]
    old, new = _num(r.get(f"{key}_old")), _num(r.get(f"{key}_new"))
    if old is None or new is None:
        return None
    d = new - old
    eff = pd.to_datetime(r.get("effective_date"), errors="coerce")
    head = f"กองทุน{FUND_NAME[fuel]} ฉบับ {str(r.get('issue_no')).split('.')[0]}" + (f" (มีผล {eff:%d/%m})" if pd.notna(eff) else "")
    if abs(d) < 0.005:
        return f"{head}: ไม่เปลี่ยน ({new:+.2f})"
    if old <= 0 and new <= 0:
        what = f"ชดเชย{'ลดลง' if d > 0 else 'เพิ่มขึ้น'} {abs(d):.2f} บาท"
    elif old >= 0 and new >= 0:
        what = f"เก็บเข้ากองทุน{'เพิ่มขึ้น' if d > 0 else 'ลดลง'} {abs(d):.2f} บาท"
    else:
        what = f"เปลี่ยน {d:+.2f} บาท"
    return f"{head}: {what} ({old:+.2f} → {new:+.2f}) → {'ดันราคาขึ้น' if d > 0 else 'ช่วยกดราคา'}"


def mm_line(eppo: pd.DataFrame, fuel: str, asof) -> str | None:
    """eppo = main.prep_eppo_sheet (Date , Oil Type , MarketingMargin , Source) ; ใช้เฉพาะแถวค่าจริง (ไม่ใช่ CARRIED)"""
    if eppo is None or eppo.empty or "MarketingMargin" not in eppo.columns:
        return None
    e = eppo[eppo["Oil Type"].astype(str).str.strip().str.lower() == EPPO_ALIAS[fuel]]
    if "Source" in e.columns:
        e = e[e["Source"].astype(str).str.upper() != "CARRIED"]
    e = e[pd.to_datetime(e["Date"]) <= pd.Timestamp(asof)].sort_values("Date")
    e = e.dropna(subset=["MarketingMargin"])
    if len(e) < 11:
        return None
    mm, med = float(e.MarketingMargin.iloc[-1]), float(e.MarketingMargin.iloc[-31:-1].median())
    d = mm - med
    if d <= -MM_LOW:
        tail = f"ต่ำกว่าค่ากลาง {abs(d):.2f} → มีแรงกดดันให้ปลีกขึ้น"
    elif d >= MM_LOW:
        tail = f"สูงกว่าค่ากลาง {d:.2f} → มีช่องให้ปลีกลด"
    else:
        tail = "ใกล้ค่ากลาง (ช่วงนี้ถูกตรึง)" if abs(d) < MM_FLAT else "ใกล้ค่ากลาง"
    return f"ค่าการตลาด (EPPO {pd.Timestamp(e['Date'].iloc[-1]):%d/%m}) {mm:.2f} · ค่ากลาง 30 วัน {med:.2f} บาท/ลิตร → {tail}"


def build(tables, asof, eppo: pd.DataFrame = None, crude_daily: dict = None, crudelog: pd.DataFrame = None) -> dict:
    """{"shared": [น้ำมันดิบ] , fuel: {"jobber": [MOPS , กองทุน] , "retail": [ค่าการตลาด , กองทุน]}} — ผิดพลาดส่วนใด = ข้ามบรรทัดนั้น"""
    def safe(fn, *a):
        try:
            return fn(*a)
        except Exception as e:                                     # noqa: BLE001
            print(f"[CONTEXT] {fn.__name__}: {e}")
            return None
    out = {"shared": [x for x in [safe(crude_line, crude_daily, asof, crudelog)] if x]}
    for fuel in ("B7", "G95"):
        fl = safe(fund_line, tables.fund, fuel, asof)
        j = [safe(mops_line, tables.mops_close, fuel, asof), fl]
        r = [safe(mm_line, eppo, fuel, asof), fl]
        out[fuel] = {"jobber": [x for x in j if x], "retail": [x for x in r if x]}
    return out


def crude_daily_live() -> dict | None:
    try:
        import crude as CR
        if CR._CACHE.get("d") is None:
            CR._CACHE["d"] = {k: CR.fetch(s, "3mo", "1d") for k, s in CR.SYMBOLS.items()}
        return CR._CACHE["d"]
    except Exception as e:                                         # noqa: BLE001
        print(f"[CONTEXT] ดึง WTI/Brent ไม่สำเร็จ: {e}")
        return None
