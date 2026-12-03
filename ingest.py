"""
Fills ENTRY_EPPO, ENTRY_MOPS and ENTRY_OILFUND_SUSTAINABILITY automatically, replacing the
manual daily data-entry step. Runs before main.py in the GitHub Actions workflow.

Sources (see project chat/README for how each was reverse-engineered from real data):
  - EPPO price structure: a predictable daily .xlsx at eppo.go.th (no scraping needed).
  - MOPS: reused from the OIL BOT project's own MopsLog tab (already captured there).
  - Oil Fund Sustainability: the official weekly PDF at offo.or.th when a new one is
    published; otherwise rolled forward from the previous day using that day's EPPO-derived
    Net Fund Impact (Total_Balance) / Daily_Subsidy (Cash_Remaining).

Auth: a single Google service account (SA_EMAIL / SA_PRIVATE_KEY env vars) needs Editor
access to the procurement_decision sheet AND read access to the OIL BOT Database sheet.
"""
import io
import os
import re
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

import openpyxl
import pdfplumber
import requests

from common import (
    SHEET_ID, OILBOT_SHEET_ID, TABS, get_token, sheets_get, sheets_append, sheets_update, sheets_replace_tab,
    col_to_dicts, excel_serial_to_date, fmt_date_us,
)

TZ = ZoneInfo("Asia/Bangkok")


def _key_str(v):
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return "" if v is None else str(v).strip()


# ============================================================
# EPPO PRICE STRUCTURE
# ============================================================
def eppo_xlsx_urls(d: date) -> list:
    """ชื่อไฟล์ที่เป็นไปได้ของวัน d : EPPO เปลี่ยนเป็นวันที่ 2 หลัก (pt-price-st-2026-11-04) ตั้งแต่ ~31/10/2026 ; เดิมไม่มี 0 นำหน้า (2026-10-4)
    ไฟล์ที่ถูกอัปโหลดซ้ำได้ชื่อ -1/-2/-3 (ตรวจแล้วเนื้อหาเท่าไฟล์หลัก 17/11/2026) จึงใช้ไฟล์หลัก"""
    folder = f"https://www.eppo.go.th/wp-content/uploads/{d.year}/{d.month:02d}"
    names = [f"pt-price-st-{d.year}-{d.month}-{d.day:02d}", f"pt-price-st-{d.year}-{d.month}-{d.day}"]
    return [f"{folder}/{n}.xlsx" for n in dict.fromkeys(names)]


def eppo_xlsx_url(d: date) -> str:
    return eppo_xlsx_urls(d)[0]


def fetch_eppo_workbook(d: date):
    for url in eppo_xlsx_urls(d):
        try:
            r = requests.get(url, timeout=30)
        except requests.RequestException as e:
            print(f"[EPPO] {d}: request failed ({type(e).__name__}) {url}")
            continue
        if r.status_code == 200:
            return openpyxl.load_workbook(io.BytesIO(r.content), data_only=True)
        print(f"[EPPO] {d}: HTTP {r.status_code} {url}")
    return None


def parse_eppo_rows(wb, d: date):
    # ชื่อแท็บเปลี่ยนรูปแบบไปมา (เจอทั้ง "Oil Price Structure" เฉยๆ และ "Oil Price Structure-รวมภาษี")
    # จับคู่แบบ "ขึ้นต้นด้วย" แทนเทียบตรงตัว
    sheet_name = next((n for n in wb.sheetnames if n.strip().startswith("Oil Price Structure")), None)
    if sheet_name is None:
        raise RuntimeError(f"EPPO xlsx for {d}: no 'Oil Price Structure*' tab found, found {wb.sheetnames}")
    ws = wb[sheet_name]
    header_row_idx = None
    for i, row in enumerate(ws.iter_rows(values_only=True), start=1):
        if row and str(row[1] or "").strip().upper().startswith("UNIT"):
            header_row_idx = i
            break
    if header_row_idx is None:
        raise RuntimeError("EPPO xlsx: header row not found")

    out = []
    for row in ws.iter_rows(min_row=header_row_idx + 1, values_only=True):
        name = str(row[1] or "").strip()
        if not name:
            break  # blank row = end of the fuel table
        ex_refin, _discount, excise, mtax, oilfund, consv, ws_price, vat_ws, ws_vat, mm, vat_mm, retail = row[2:14]
        out.append({
            "oil_type": name,
            "ex_refin": ex_refin, "excise": excise, "mtax": mtax, "oilfund": oilfund,
            "consv": consv, "wholesale": ws_price, "vat_ws": vat_ws, "ws_vat": ws_vat,
            "mm": mm, "vat_mm": vat_mm, "retail": retail,
        })
    return out


def load_consumption_ref(tok):
    rows = sheets_get(tok, SHEET_ID, f"{TABS['NATIONAL_CONSUMPTION_REF']}!A1:H20")
    ref = {}
    for r in col_to_dicts(rows):
        key = str(r.get("EPPO Oil Type Key") or "").strip()
        avg = r.get("Avg by Key (ล้านลิตร/วัน)")
        if key and isinstance(avg, (int, float)):
            ref[key] = float(avg)
    return ref


# คอลัมน์ B..M ของ Entry_Eppo ตามลำดับจริงในชีท (ไม่รวม Date/Avg Consumption/Estimated */Obs Rank
# ซึ่งคำนวณ/จัดการแยกต่างหากตอนสร้างแถว)
EPPO_PRICE_COLS = [
    "oil type", "EX-REFIN.", "EXCISE TAX", "M. TAX", "OIL FUND", "CONSV. FUND",
    "WHOLESALE (WS)", "VAT (WS)", "WS&VAT", "MARKETING MARGIN", "VAT (MM)", "RETAIL",
]


def ensure_eppo_source_header(tok):
    """คอลัมน์ S 'Source' บอกว่าแถวนี้มาจากไฟล์ EPPO จริง (FRESH) หรือลากค่าเดิมมา (CARRIED) —
    main.py ใช้ตรวจว่าค่า ExRef/กองทุนใน dashboard เก่าแค่ไหน (เดิมแยกไม่ออก จึงตัดสินใจจากค่าค้างโดยไม่รู้ตัว)"""
    head = sheets_get(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!S1:S1")
    if not head or not head[0] or head[0][0] != "Source":
        sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!S1", [["Source"]])


def carry_forward_eppo(tok, existing_dicts, obs_count, date_str):
    """ไม่มีไฟล์ EPPO วันนี้ (เช่น วันหยุด/ยังไม่เผยแพร่) — ตามหลักที่ตกลงไว้ ให้ใช้ตัวเลขของ
    วันก่อนหน้าซ้ำแทนที่จะปล่อยช่องว่าง (ราคายังไม่เปลี่ยนจนกว่าจะมีประกาศใหม่จริง)"""
    dated = [(excel_serial_to_date(r.get("Date")), r) for r in existing_dicts if r.get("Date") is not None]
    if not dated:
        print("[EPPO] no previous rows to carry forward from, skipping")
        return None
    latest_date = max(d for d, _ in dated)
    latest_rows = [r for d, r in dated if d == latest_date]

    new_rows = []
    day_net_impact = 0.0
    for r in latest_rows:
        ot = r.get("oil type")
        obs_count[ot] = obs_count.get(ot, 0) + 1
        subsidy = r.get("Estimated Subsidy (mn baht/day)") or 0
        collection = r.get("Estimated Collection (mn baht/day)") or 0
        net_impact = round(collection - subsidy, 2)
        day_net_impact += net_impact
        row = [date_str] + [r.get(c) for c in EPPO_PRICE_COLS]
        row += [r.get("Avg Consumption (mn L/day)"), subsidy, collection, net_impact, obs_count[ot], "CARRIED"]
        new_rows.append(row)

    ensure_eppo_source_header(tok)
    sheets_append(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A1:S1", new_rows)
    print(f"[EPPO] carried forward {len(new_rows)} rows from {latest_date} as {date_str}")
    return {"date_str": date_str, "net_impact": day_net_impact,
            "subsidy": sum(r.get("Estimated Subsidy (mn baht/day)") or 0 for r in latest_rows),
            "collection": sum(r.get("Estimated Collection (mn baht/day)") or 0 for r in latest_rows)}


EPPO_HEAL_DAYS = 60     # ย้อนตรวจแถว CARRIED ที่ยังไม่ถูกแทนด้วยไฟล์จริงกี่วัน


def build_eppo_rows(fuel_rows, date_str, consumption, rank_of):
    """แปลงแถวจากไฟล์ EPPO เป็นแถวของ Entry_Eppo (คอลัมน์ A..S, Source = FRESH) ; rank_of(oil_type) คืนค่า Obs Rank"""
    out, day_net = [], 0.0
    for f in fuel_rows:
        avg = consumption.get(f["oil_type"])
        oilfund = f["oilfund"] if isinstance(f["oilfund"], (int, float)) else None
        if avg and oilfund is not None:
            net = oilfund * avg
            subsidy, collection = max(0.0, -net), max(0.0, net)
            day_net += net
        else:
            subsidy = collection = 0.0
            avg = avg or ""
        out.append([
            date_str, f["oil_type"], f["ex_refin"], f["excise"], f["mtax"], f["oilfund"],
            f["consv"], f["wholesale"], f["vat_ws"], f["ws_vat"], f["mm"], f["vat_mm"], f["retail"],
            avg, round(subsidy, 2), round(collection, 2), round(collection - subsidy, 2), rank_of(f["oil_type"]), "FRESH",
        ])
    return out, day_net


def heal_carried_eppo(tok, existing, existing_dicts, today, consumption=None):
    """แถว CARRIED เกิดตอนไฟล์ยังไม่ออก ; เมื่อไฟล์จริงออกทีหลัง ต้องแทนที่ (เดิมข้ามเพราะถือว่า 'บันทึกแล้ว'
    ทำให้ค่าค้างอยู่ตลอด) — แทนที่เฉพาะเมื่อจำนวนแถวเท่าเดิม เพื่อไม่ทำแถวอื่นเลื่อน"""
    by_date = {}
    for i, r in enumerate(existing_dicts):
        d = excel_serial_to_date(r.get("Date"))
        if d is not None:
            by_date.setdefault(d, []).append((i + 2, r))     # แถวที่ 1 = หัวคอลัมน์ ; existing_dicts เริ่มที่แถว 2
    def sig(rows):
        return sorted((str(r.get("oil type")), r.get("EX-REFIN."), r.get("OIL FUND")) for _, r in rows)

    def is_provisional(d, rows):
        labels = {str(r.get("Source") or "").strip().upper() for _, r in rows}
        if labels == {"CARRIED"}:
            return True
        if "FRESH" in labels or "CARRIED" in labels:
            return False
        # แถวเก่าที่ยังไม่มีคอลัมน์ Source: ค่า ExRef/กองทุนเหมือนวันก่อนหน้าทุกชนิด = ลากค่ามา (วิธีเดียวกับที่ dashboard ใช้ตัดสิน)
        prev = max((p for p in by_date if p < d), default=None)
        return prev is not None and sig(rows) == sig(by_date[prev])

    todo = sorted((d for d, rows in by_date.items()
                   if today - timedelta(days=EPPO_HEAL_DAYS) <= d <= today and is_provisional(d, rows)), reverse=True)
    healed = 0
    for d in todo:
        wb = fetch_eppo_workbook(d)
        if wb is None:
            continue
        rows = by_date[d]
        fuel_rows = parse_eppo_rows(wb, d)
        if len(fuel_rows) != len(rows):
            print(f"[EPPO] {d}: file has {len(fuel_rows)} fuels but sheet has {len(rows)} carried rows — not replacing")
            continue
        consumption = consumption if consumption is not None else load_consumption_ref(tok)
        new_rows, _ = build_eppo_rows(fuel_rows, fmt_date_us(d), consumption, lambda ot: None)
        first, last = rows[0][0], rows[-1][0]
        if last - first + 1 != len(rows):
            print(f"[EPPO] {d}: carried rows are not contiguous — not replacing")
            continue
        for nr, (_, old) in zip(new_rows, rows):
            nr[17] = old.get("Obs Rank")
        sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A{first}:S{last}", new_rows)
        head = [str(h) for h in existing[0]] if existing else []
        for nr, (_, r) in zip(new_rows, rows):
            if len(head) >= len(nr):
                r.update({k: v for k, v in zip(head, nr) if k != "Date"})
            r["Source"] = "FRESH"
        healed += 1
        print(f"[EPPO] replaced carried rows of {d} with the real file ({len(rows)} rows)")
    recarry_eppo(tok, by_date, today)          # ทุกรอบ : เขียนเฉพาะวันที่ค่าที่ลากมาไม่ตรงกับวันก่อนหน้า
    return healed


def recarry_eppo(tok, by_date: dict, today: date) -> int:
    """แถว CARRIED หลังวันที่เพิ่งถูกแทนด้วยไฟล์จริง (เช่น เสาร์–อาทิตย์ 7–8/11 ที่ลากค่า 30/10 มา เพราะตอนนั้นไฟล์ 2–6/11 ยังหาไม่เจอ)
    ต้องลากค่าใหม่จากวันก่อนหน้าที่ถูกต้อง ; ไล่วันจากเก่าไปใหม่ให้ต่อกันเป็นทอด ; คง Date/Obs Rank และป้าย CARRIED
    ทำเฉพาะเมื่อชนิดน้ำมันตรงกันครบและแถวติดกัน (ไม่ทำแถวอื่นเลื่อน)"""
    vals = EPPO_PRICE_COLS + ["Avg Consumption (mn L/day)", "Estimated Subsidy (mn baht/day)", "Estimated Collection (mn baht/day)"]
    fixed = 0
    days = sorted(d for d in by_date if today - timedelta(days=EPPO_HEAL_DAYS) <= d <= today)
    for d in days:
        rows = by_date[d]
        if {str(r.get("Source") or "").strip().upper() for _, r in rows} != {"CARRIED"}:
            continue
        prev = max((p for p in by_date if p < d), default=None)
        if prev is None:
            continue
        src = {str(r.get("oil type")): r for _, r in by_date[prev]}
        if sorted(src) != sorted(str(r.get("oil type")) for _, r in rows):
            print(f"[EPPO] {d}: oil types differ from {prev} — not re-carrying")
            continue
        if all(all(r.get(c) == src[str(r.get("oil type"))].get(c) for c in vals) for _, r in rows):
            continue
        first, last = rows[0][0], rows[-1][0]
        if last - first + 1 != len(rows):
            print(f"[EPPO] {d}: carried rows are not contiguous — not re-carrying")
            continue
        out = []
        for _, r in rows:
            s = src[str(r.get("oil type"))]
            subsidy = s.get("Estimated Subsidy (mn baht/day)") or 0
            collection = s.get("Estimated Collection (mn baht/day)") or 0
            out.append([fmt_date_us(d)] + [s.get(c) for c in EPPO_PRICE_COLS]
                       + [s.get("Avg Consumption (mn L/day)"), subsidy, collection, round(collection - subsidy, 2), r.get("Obs Rank"), "CARRIED"])
            r.update({c: s.get(c) for c in vals})
        sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A{first}:S{last}", out)
        fixed += 1
        print(f"[EPPO] re-carried {d} from {prev} ({len(rows)} rows)")
    return fixed


def ingest_eppo(tok, today: date):
    existing = sheets_get(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A1:S5000")
    existing_dicts = col_to_dicts(existing)
    # Date เก็บเป็น serial number ของ Sheets ไม่ใช่ string — ต้องแปลงก่อนเทียบ ไม่งั้นจะไม่มีวันตรงกัน
    seen_dates = {excel_serial_to_date(r.get("Date")) for r in existing_dicts if r.get("Date") is not None}
    obs_count = {}
    for r in existing_dicts:
        ot = r.get("oil type")
        if ot:
            obs_count[ot] = obs_count.get(ot, 0) + 1

    # แถวที่ลากค่าเก่ามา (CARRIED) ไม่นับว่าบันทึกแล้ว — ลองแทนที่ด้วยไฟล์จริงทุกรอบ
    heal_carried_eppo(tok, existing, existing_dicts, today)
    today_rows = [r for r in existing_dicts if excel_serial_to_date(r.get("Date")) == today]

    date_str = fmt_date_us(today)
    if today in seen_dates:
        print(f"[EPPO] {date_str} already recorded ({'carried values, real file not available yet' if any(str(r.get('Source') or '').upper() == 'CARRIED' for r in today_rows) else 'present'}), skipping")
        return None

    wb = fetch_eppo_workbook(today)
    if wb is None:
        print(f"[EPPO] {eppo_xlsx_url(today)} not published yet — carrying forward yesterday's values")
        return carry_forward_eppo(tok, existing_dicts, obs_count, date_str)

    consumption = load_consumption_ref(tok)
    fuel_rows = parse_eppo_rows(wb, today)

    def rank_of(ot):
        obs_count[ot] = obs_count.get(ot, 0) + 1
        return obs_count[ot]

    new_rows, day_net_impact = build_eppo_rows(fuel_rows, date_str, consumption, rank_of)
    ensure_eppo_source_header(tok)
    sheets_append(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A1:S1", new_rows)
    print(f"[EPPO] appended {len(new_rows)} rows for {date_str}, day net impact = {day_net_impact:.2f}")
    return {"date_str": date_str, "net_impact": day_net_impact,
            "subsidy": sum(r[14] for r in new_rows), "collection": sum(r[15] for r in new_rows)}


# ============================================================
# MOPS (reused from OIL BOT's own MopsLog)
# ============================================================
def ingest_mops(tok, today: date):
    mops_rows = col_to_dicts(sheets_get(tok, OILBOT_SHEET_ID, "MopsLog!A1:J20000"))
    by_date = {}
    for r in mops_rows:
        d = excel_serial_to_date(r.get("mops_date"))
        if d:
            by_date[d] = r  # later rows overwrite earlier ones for the same date (last wins)

    existing = col_to_dicts(sheets_get(tok, SHEET_ID, f"{TABS['ENTRY_MOPS']}!A1:F20000"))
    # Date เก็บเป็น serial number ของ Sheets ไม่ใช่ string — ต้องแปลงก่อนเทียบ ไม่งั้นจะไม่มีวันตรงกัน
    seen = {excel_serial_to_date(r.get("Date")) for r in existing if r.get("Date") is not None}
    obs_count = {"95": 0, "DS": 0}
    # ราคาล่าสุดที่เคยบันทึกไว้ต่อชนิด — ใช้เป็นฐานถ้าวันนี้ไม่มีข้อมูลใหม่เลย (เริ่มจากของเดิมในชีท)
    last_price = {}
    row_of = {}  # (date, key) -> (เลขแถวในชีท, ราคา)
    for i, r in enumerate(existing):
        # Normalized Key ของ G95 อ่านกลับมาเป็นเลข 95 (หรือข้อความ "95" ในแถวเก่า) ต้องเทียบเป็นสตริงเสมอ
        # ไม่งั้น `95 in {"95": ..}` เป็น False แล้วไปหยิบราคาจากแถวข้อความเก่าๆ มาเป็น "ราคาล่าสุด"
        k = _key_str(r.get("Normalized Key"))
        if k in obs_count:
            obs_count[k] += 1
            last_price[k] = r.get("Price (USD/BBL)")
            d = excel_serial_to_date(r.get("Date"))
            if d:
                row_of[(d, k)] = (i + 2, r.get("Price (USD/BBL)"))

    # แถว carry-forward ของวันหนึ่งอาจถูกเขียนไว้ก่อนที่ราคาปิดจริงจะโพสต์ในไลน์ (ปิดตลาดโพสต์เย็น แต่ cron รันตั้งแต่เช้า)
    # ให้ MopsLog เป็นแหล่งความจริง: วันที่มีใน MopsLog ใช้ค่าจริง วันที่ไม่มีใช้ค่าของวันก่อนหน้า (ตามหลัก carry-forward)
    # ทำเฉพาะวันตั้งแต่ที่ MopsLog เริ่มมีข้อมูลเป็นต้นไป — ข้อมูลเก่าที่กรอกมือก่อนหน้านั้นไม่แตะ
    first_log = min(by_date) if by_date else None
    field_of = {"95": "g95_price", "DS": "diesel_price"}
    expected = {}
    for (d, k), (row_no, price) in sorted(row_of.items()):
        if first_log is None or d < first_log:
            expected[k] = price
            continue
        official = by_date[d].get(field_of[k]) if d in by_date else None
        exp = official if isinstance(official, (int, float)) else expected.get(k, price)
        expected[k] = exp
        if isinstance(price, (int, float)) and abs(exp - price) > 0.005:
            sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_MOPS']}!C{row_no}", [[exp]])
            print(f"[MOPS] corrected {d} {k}: {price} -> {exp}")
    for k, v in expected.items():
        last_price[k] = v

    new_rows = []
    got_today = False
    for d in sorted(by_date):
        if d in seen:
            continue
        date_str = fmt_date_us(d)
        r = by_date[d]
        obs_count["95"] += 1
        obs_count["DS"] += 1
        last_price["95"], last_price["DS"] = r.get("g95_price"), r.get("diesel_price")
        new_rows.append([date_str, "G95", last_price["95"], "", "95", obs_count["95"]])
        new_rows.append([date_str, "DS", last_price["DS"], "", "DS", obs_count["DS"]])
        if d == today:
            got_today = True

    if today not in seen and not got_today and last_price:
        # OIL BOT ไม่มี MOPS ของวันนี้เลย (เช่น ไม่มีคนโพสต์ในกลุ่ม LINE วันนั้น) — ใช้ราคาล่าสุด
        # ที่มีซ้ำแทนตามหลักที่ตกลงไว้ แทนที่จะปล่อยช่องว่าง
        date_str = fmt_date_us(today)
        for fuel_label, key in (("G95", "95"), ("DS", "DS")):
            if last_price.get(key) is not None:
                obs_count[key] += 1
                new_rows.append([date_str, fuel_label, last_price[key], "", key, obs_count[key]])
        print(f"[MOPS] no data for {today} — carried forward last known prices")

    sheets_append(tok, SHEET_ID, f"{TABS['ENTRY_MOPS']}!A1:F1", new_rows)
    print(f"[MOPS] appended {len(new_rows)} rows ({len(new_rows) // 2} dates)")


# ============================================================
# ฟีดสัญญาณตลาดจาก OIL BOT (Trend Mops, ประกาศ "มีปรับขึ้น/ลง", ประกาศกองทุน, MOPS ปิด, ราคา Jobber)
# ============================================================
FEED_DAYS_PRICES = 21          # เก็บราคา Jobber ย้อนหลังกี่วัน (ใช้คำนวณผลลัพธ์ของคำแนะนำใน DecisionLog)


def cell_date(v):
    """Sheets อาจคืนวันที่เป็นเลขลำดับ (เมื่อ worker เขียนแบบ USER_ENTERED แล้ว Sheets แปลง 2026-10-21 เป็นวันที่) หรือข้อความ — รับทั้งสองแบบ -> 'YYYY-MM-DD'"""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return excel_serial_to_date(v).isoformat() if v > 1 else ""
    s_ = str(v or "").strip()
    return s_[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", s_) else s_


def cell_time(v):
    """เวลา: เศษส่วนของวัน (0.979 = 23:30) หรือข้อความ HH:MM[:SS] -> 'HH:MM'"""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        frac = float(v) - int(v)
        mins = int(round(frac * 24 * 60)) % (24 * 60)
        return f"{mins // 60:02d}:{mins % 60:02d}"
    s_ = str(v or "").strip()
    m = re.match(r"^(\d{1,2}):(\d{2})", s_)
    return f"{int(m.group(1)):02d}:{m.group(2)}" if m else s_


def cell_datetime(v):
    """วันเวลา (เลขลำดับหรือข้อความ) -> 'YYYY-MM-DD HH:MM'"""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return f"{cell_date(v)} {cell_time(v)}"
    s_ = str(v or "").strip()
    return s_[:16] if re.match(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}", s_) else s_


def _feed_rows(tok, src_tab, columns, conv=None):
    """อ่านแท็บจาก OIL BOT แล้วคืนแถว [หัว] + ข้อมูล เฉพาะคอลัมน์ที่ต้องการ (ตามชื่อคอลัมน์ต้นทาง)
    conv = {ชื่อคอลัมน์: ฟังก์ชันแปลงค่า} (วัน/เวลาที่ Sheets เก็บเป็นตัวเลข)"""
    conv = conv or {}
    values = sheets_get(tok, OILBOT_SHEET_ID, f"{src_tab}!A1:Z100000")
    if not values:
        return [list(columns)]
    head = [str(h).strip() for h in values[0]]
    idx = [head.index(c) if c in head else None for c in columns]
    out = [list(columns)]
    for r in values[1:]:
        row = ["" if i is None or i >= len(r) else r[i] for i in idx]
        out.append([conv.get(c, lambda x: x)(v) for c, v in zip(columns, row)])
    return out


def effective_datetime(d: str, t: str, eff_t: str) -> datetime:
    """เวลาที่ราคามีผล จากวันที่โพสต์ d (YYYY-MM-DD), เวลาโพสต์ t (HH:MM) และ effective_time ที่ระบุในข้อความ eff_t (HH:MM หรือว่าง)
    - ไม่ระบุ effective_time = เวลาโพสต์
    - ระบุและไม่น้อยกว่าเวลาโพสต์เกิน 2 ชม. = เวลานั้นของวันเดียวกัน
    - ระบุและน้อยกว่าเวลาโพสต์เกิน 2 ชม. : โพสต์ตั้งแต่ 12:00 = ประกาศล่วงหน้าของเช้าวันถัดไป (วันถัดไป) ;
      โพสต์ก่อน 12:00 = ราคาย้อนหลังที่มีผลไปแล้วเช้าวันนี้ (วันเดียวกัน) — เดิมเลื่อนเป็นวันถัดไปทั้งสองกรณี ทำให้ราคาตอนเช้าผิดวัน 24 ชม."""
    posted = datetime.strptime(f"{d} {t or '00:00'}", "%Y-%m-%d %H:%M")
    if not re.match(r"^\d{1,2}:\d{2}$", eff_t):
        return posted
    cand = datetime.strptime(f"{d} {eff_t.zfill(5)}", "%Y-%m-%d %H:%M")
    if cand < posted - timedelta(hours=2) and posted.hour >= 12:
        return cand + timedelta(days=1)
    return cand


def _prices_feed(tok):
    """PriceLog -> Entry_Prices (provider, warehouse, fuel, price, effective, posted) เฉพาะ FEED_DAYS_PRICES วันล่าสุด
    effective = วัน/เวลาที่ราคามีผล (ดู effective_datetime)"""
    rows = col_to_dicts(sheets_get(tok, OILBOT_SHEET_ID, "PriceLog!A1:Q200000"))
    cutoff = (datetime.now(TZ) - timedelta(days=FEED_DAYS_PRICES)).strftime("%Y-%m-%d")
    out = [["provider", "warehouse", "fuel", "price", "effective", "posted"]]
    for r in rows:
        d, t = cell_date(r.get("update_date")), cell_time(r.get("update_time"))
        price = r.get("price")
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", d) or d < cutoff or not isinstance(price, (int, float)):
            continue
        eff = effective_datetime(d, t, cell_time(r.get("effective_time")))
        posted = f"{d} {t[:5]}" if re.match(r"^\d{1,2}:\d{2}", str(t)) else ""       # เวลาที่ราคาถูกโพสต์ (ใช้กับฟีเจอร์ "รู้ ณ เวลาตัดสินใจ")
        out.append([r.get("provider"), r.get("warehouse_name"), r.get("fuel_type"), price, eff.strftime("%Y-%m-%d %H:%M"), posted])
    return out


def ingest_feeds(tok):
    """คัดลอกสัญญาณจากชีท OIL BOT มาไว้ในชีทนี้ (main.py อ่านชีทนี้ผ่าน CSV สาธารณะ ไม่มี credential)"""
    I_COLS = ["msg_date", "msg_time", "kind", "b", "d", "wti", "wti_chg", "brent", "brent_chg"]
    H_COLS = ["msg_date", "msg_time", "provider", "direction", "scope", "stated_time", "has_rate", "rates"]
    F_COLS = ["msg_date", "msg_time", "issue_no", "effective_date", "diesel_old", "diesel_new", "benzene_old", "benzene_new"]
    M_COLS = ["msg_date", "msg_time", "mops_date", "g95", "g95_chg", "diesel", "diesel_chg"]
    P_COLS = ["provider", "warehouse", "fuel", "price", "effective", "posted"]
    C_COLS = ["msg_date", "msg_time", "mops_date", "nymex", "nymex_chg", "brent", "brent_chg"]
    plan = [
        (TABS["FEED_INTRADAY"], I_COLS, lambda: _feed_rows(tok, "IntradayMops", I_COLS, {"msg_date": cell_date, "msg_time": cell_time})),
        (TABS["FEED_HEADSUP"], H_COLS, lambda: _feed_rows(tok, "HeadsUp", H_COLS, {"msg_date": cell_date, "msg_time": cell_time, "stated_time": cell_time})),
        (TABS["FEED_FUND_NOTICE"], F_COLS, lambda: _feed_rows(tok, "FundNotice", F_COLS, {"msg_date": cell_date, "msg_time": cell_time, "effective_date": cell_date})),
        (TABS["FEED_MOPS_CLOSE"], M_COLS, lambda: _mops_close_feed(tok)),
        (TABS["FEED_PRICES"], P_COLS, lambda: _prices_feed(tok)),
        (TABS["FEED_CRUDE"], C_COLS, lambda: _feed_rows(tok, "CrudeLog", C_COLS, {"msg_date": cell_date, "msg_time": cell_time, "mops_date": cell_date})),
    ]
    failed = []
    for title, cols, build in plan:
        try:
            rows = build()
            sheets_replace_tab(tok, SHEET_ID, title, rows)
            print(f"[FEED] {title}: {len(rows) - 1} rows")
        except Exception as e:           # แท็บต้นทางอาจยังไม่ถูกสร้าง (worker สร้างเองตอนมีข้อความชนิดนั้นเป็นครั้งแรก)
            print(f"[FEED] {title} skipped: {e}")
            failed.append(title)
            try:                         # ให้แท็บปลายทางมีอยู่พร้อมหัวคอลัมน์เสมอ — main.py จะเห็นเป็นฟีดว่าง ไม่ใช่แท็บที่หายไป
                sheets_replace_tab(tok, SHEET_ID, title, [cols])
            except Exception as e2:
                print(f"[FEED] {title} could not create header-only tab: {e2}")
    return failed


def _mops_close_feed(tok):
    """MopsLog (OIL BOT) -> สคีมา mops_close: msg_date, msg_time, mops_date, g95, g95_chg, diesel, diesel_chg"""
    rows = col_to_dicts(sheets_get(tok, OILBOT_SHEET_ID, "MopsLog!A1:L100000"))
    out = [["msg_date", "msg_time", "mops_date", "g95", "g95_chg", "diesel", "diesel_chg"]]
    for r in rows:
        ts = cell_datetime(r.get("timestamp_logged"))
        if len(ts) < 16:
            continue
        md = cell_date(r.get("mops_date"))
        out.append([ts[:10], ts[11:16], md, r.get("g95_price"), r.get("g95_change"), r.get("diesel_price"), r.get("diesel_change")])
    return out


# ============================================================
# OIL FUND SUSTAINABILITY
# ============================================================
def latest_offo_report():
    r = requests.get("https://www.offo.or.th/th/estimate/fuelfund-status", timeout=30)
    r.raise_for_status()
    links = re.findall(r'href="(https://www\.offo\.or\.th/sites/default/files/estimate/files/[^"]+\.(?:pdf|png|jpg))"', r.text)
    dated = []
    for url in links:
        m = re.search(r"(\d{2})-(\d{2})-(\d{2})", url)  # ...69-06-07... = yy-mm-dd (BE year)
        if m:
            yy, mm, dd = (int(x) for x in m.groups())
            try:
                dated.append((date(2500 + yy - 543, mm, dd), url))
            except ValueError:
                continue
    if not dated:
        return None, None
    dated.sort(key=lambda x: x[0])
    return dated[-1]  # (end_date, url)


def _num(cell):
    """แปลงข้อความในเซลล์ตารางเป็นตัวเลข — ตัดช่องว่าง/ขึ้นบรรทัดใหม่ที่ pdfplumber
    บางทีแทรกกลางตัวเลขออกก่อน (เช่น '7 ,200' หรือมีบรรทัดอื่นปนมาด้วย '\\n-95,861')"""
    if cell is None:
        return None
    s = re.sub(r"\s+", "", str(cell))
    nums = re.findall(r"-?[\d,]+(?:\.\d+)?", s)
    return float(nums[-1].replace(",", "")) if nums else None


def parse_offo_pdf(url):
    """อ่านค่าจากตารางในรายงาน PDF โดยตรง (ไม่ใช้ regex บนข้อความดิบ ซึ่งพัง่ายเพราะ
    pdfplumber มักแทรกช่องว่าง/ตัดบรรทัดกลางตัวเลขตอนแปลงตารางเป็นข้อความ) ใช้คอลัมน์
    "รวม" (น้ำมัน+LPG รวมกัน ก่อนปรับด้วยเงินเรี่ยไร) เพราะเช็คกับตัวอย่างจริงแล้วตรงและ
    ไม่มีปัญหาการตัดบรรทัดแบบคอลัมน์ขวาสุด "ฐานะกองทุนรวม"."""
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    if not url.lower().endswith(".pdf"):
        return None  # รายงานที่เป็นรูปภาพ (.png/.jpg) อ่านอัตโนมัติไม่ได้ ต้องกรอกมือ

    balance = cash = None
    with pdfplumber.open(io.BytesIO(r.content)) as pdf:
        for page in pdf.pages:
            for table in page.extract_tables():
                for row in table:
                    label = "".join(str(c) for c in row if c) if row else ""
                    if cash is None and "เงินฝากที่กรมบัญชีกลาง" in label:
                        cash = _num(row[6]) if len(row) > 6 else None
                    if balance is None and "ฐานะกองทุน" in label and "สุทธิ" in label:
                        balance = _num(row[6]) if len(row) > 6 else None

    return {"balance": balance, "cash": cash} if balance is not None and cash is not None else None


def runway_status(runway, settings):
    if runway is None:
        return "OK"
    if runway <= settings.get("critical_runway_days", 20):
        return "CRITICAL"
    if runway <= settings.get("watch_runway_days", 35):
        return "WATCH"
    return "OK"


def load_fund_settings(tok):
    rows = sheets_get(tok, SHEET_ID, f"{TABS['SETTING']}!J1:K10")
    out = {}
    key_map = {"critical runway days": "critical_runway_days", "watch runway days": "watch_runway_days"}
    for r in rows:
        if len(r) >= 2:
            k = key_map.get(str(r[0]).strip().lower())
            if k:
                try:
                    out[k] = float(r[1])
                except (TypeError, ValueError):
                    pass
    return out


def to_float(v):
    """ค่าจากชีทเป็น float ; ว่าง/ข้อความที่แปลงไม่ได้ = None"""
    if v is None or isinstance(v, bool):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def last_numeric(rows: list, key: str):
    """ค่าตัวเลขล่าสุดของคอลัมน์ key ย้อนจากท้ายตาราง ; None ถ้าไม่มีเลย"""
    for r in reversed(rows):
        v = to_float(r.get(key))
        if v is not None:
            return v
    return None


def eppo_daily_totals(eppo_dicts):
    """รวมเงินอุดหนุน/เงินไหลเข้าต่อวันจากแถว Entry_Eppo แยกตามวัน -> {date: (subsidy, collection)}"""
    out = {}
    for r in eppo_dicts:
        d = excel_serial_to_date(r.get("Date"))
        if d is None:
            continue
        sub = to_float(r.get("Estimated Subsidy (mn baht/day)")) or 0.0
        col = to_float(r.get("Estimated Collection (mn baht/day)")) or 0.0
        a, b = out.get(d, (0.0, 0.0))
        out[d] = (a + sub, b + col)
    return out


def oilfund_blank_fills(existing, totals, settings):
    """แถวกองทุนที่ Daily_Subsidy ว่างแต่ Entry_Eppo มีข้อมูลของวันนั้น -> [(เลขแถวในชีท, [D..H])]
    ไม่แตะยอดคงเหลือ (B,C) ; คำนวณเฉพาะเงินอุดหนุน/ไหลเข้า/ผลกระทบสุทธิ/Runway/สถานะ"""
    fills = []
    for i, r in enumerate(existing):
        if to_float(r.get("Daily_Subsidy (ล้านบาท/วัน)")) is not None:
            continue
        d = excel_serial_to_date(r.get("Date"))
        cash = to_float(r.get("Cash_Remaining (ล้านบาท)"))
        if d is None or cash is None or d not in totals:
            continue
        sub, col = totals[d]
        runway = round(cash / sub, 2) if sub else None
        fills.append((i + 2, [round(sub, 2), round(col, 2), round(col - sub, 2),
                               runway if runway is not None else "", runway_status(runway, settings)]))
    return fills


def backfill_oilfund_blanks(tok, existing):
    """เติมช่องเงินอุดหนุน/Runway ที่ว่างค้างจากข้อมูล EPPO ในชีท (ไม่พึ่งผลของ ingest_eppo รอบนี้ ซึ่งเป็น None เมื่อบันทึกวันนั้นไปแล้ว)"""
    if not any(to_float(r.get("Daily_Subsidy (ล้านบาท/วัน)")) is None for r in existing):
        return 0
    eppo = col_to_dicts(sheets_get(tok, SHEET_ID, f"{TABS['ENTRY_EPPO']}!A1:S5000"))
    fills = oilfund_blank_fills(existing, eppo_daily_totals(eppo), load_fund_settings(tok))
    keys = ["Daily_Subsidy (ล้านบาท/วัน)", "Daily_Collection (ล้านบาท/วัน)", "Net_Fund_Impact (ล้านบาท/วัน)", "Runway_Days", "Status"]
    for row_num, vals in fills:
        sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_OILFUND_SUSTAINABILITY']}!D{row_num}:H{row_num}", [vals])
        existing[row_num - 2].update(dict(zip(keys, vals)))
    if fills:
        print(f"[OILFUND] filled blank subsidy/runway for {len(fills)} rows from Entry_Eppo")
    return len(fills)


def ingest_oilfund(tok, today: date, eppo_result):
    existing = col_to_dicts(sheets_get(tok, SHEET_ID, f"{TABS['ENTRY_OILFUND_SUSTAINABILITY']}!A1:H5000"))
    if not existing:
        print("[OILFUND] no existing rows to roll forward from, skipping")
        return
    backfill_oilfund_blanks(tok, existing)
    last = existing[-1]
    last_date = excel_serial_to_date(last["Date"])
    if last_date is None:
        print("[OILFUND] could not parse last row's date, skipping")
        return

    if last_date == today:
        # แถวของวันนี้มีอยู่แล้ว — ถ้า Daily_Subsidy ยังว่าง (รันรอบก่อนหน้านี้ตอน EPPO ของวันนี้
        # ยังไม่เผยแพร่) แต่ตอนนี้มี eppo_result แล้ว ให้อัปเดตแถวเดิมให้ถูกต้องแทนที่จะปล่อยว่างค้างไว้
        subsidy_blank = last.get("Daily_Subsidy (ล้านบาท/วัน)") in (None, "")
        if subsidy_blank and eppo_result and len(existing) >= 2:
            prev = existing[-2]
            prev_balance = float(prev["Total_Balance (ล้านบาท)"])
            prev_cash = float(prev["Cash_Remaining (ล้านบาท)"])
            settings = load_fund_settings(tok)
            subsidy, collection, net_impact = eppo_result["subsidy"], eppo_result["collection"], eppo_result["net_impact"]
            balance = round(prev_balance + net_impact, 2)
            cash = round(prev_cash - subsidy, 2)
            runway = round(cash / subsidy, 2) if subsidy else None
            status = runway_status(runway, settings)
            row_num = len(existing) + 1  # +1 สำหรับแถวหัวตาราง
            sheets_update(tok, SHEET_ID, f"{TABS['ENTRY_OILFUND_SUSTAINABILITY']}!B{row_num}:H{row_num}",
                          [[balance, cash, round(subsidy, 2), round(collection, 2), round(net_impact, 2),
                            runway if runway is not None else "", status]])
            print(f"[OILFUND] {today}: filled in Daily_Subsidy/Collection/Runway now that EPPO data is available (was blank)")
        else:
            print(f"[OILFUND] already up to date ({last_date})")
        return
    if last_date > today:
        print(f"[OILFUND] already up to date ({last_date})")
        return

    settings = load_fund_settings(tok)
    report_end, report_url = latest_offo_report()
    official_date = report_end + timedelta(days=1) if report_end else None

    new_rows = []
    balance = to_float(last["Total_Balance (ล้านบาท)"])
    cash = to_float(last["Cash_Remaining (ล้านบาท)"])
    if balance is None or cash is None:
        print("[OILFUND] last row has no balance/cash — needs manual entry, skipping")
        return
    # แถวล่าสุดมักมี Daily_Subsidy/Net_Fund_Impact ว่าง (วันหยุด/EPPO ยังไม่ออก) — ใช้ค่าล่าสุดที่เป็นตัวเลขย้อนขึ้นไป
    # (เดิม float("") ล้มทุกรอบหลังแถวว่างแรก ทำให้ฐานะกองทุนค้างหลายวัน) ถ้าไม่มีเลยใช้ 0 = ไม่ขยับยอดโดยเดา
    prev_subsidy = last_numeric(existing, "Daily_Subsidy (ล้านบาท/วัน)") or 0.0
    prev_net_impact = last_numeric(existing, "Net_Fund_Impact (ล้านบาท/วัน)") or 0.0

    # ถ้าห่างจากแถวล่าสุดเกิน 7 วัน (เช่น สคริปต์นี้ไม่เคยรันมานาน) อย่า backfill ทุกวันด้วยอัตรา
    # เก่าๆ ซ้ำๆ (ประมาณการเพี้ยนสะสม) — ข้ามช่วงที่ไม่มีข้อมูลไปเลย แล้วเริ่มนับใหม่จาก
    # รายงานทางการล่าสุด (ถ้ามีออกมาระหว่างนั้น) หรือไม่ก็วันนี้ โดยใช้ยอดล่าสุดที่มีเป็นฐาน
    gap_days = (today - last_date).days
    if gap_days > 7:
        if official_date and official_date > last_date:
            print(f"[OILFUND] gap of {gap_days} days — skipping ahead to the latest official report ({official_date}) instead of backfilling every day")
            d = official_date
        else:
            print(f"[OILFUND] gap of {gap_days} days and no newer official report — skipping ahead to today, carrying forward the last known balance as-is")
            d = today
    else:
        d = last_date + timedelta(days=1)
    while d <= today:
        date_str = d.isoformat()
        if official_date == d:
            parsed = parse_offo_pdf(report_url)
            if parsed:
                balance, cash = parsed["balance"], parsed["cash"]
                print(f"[OILFUND] {date_str}: using official report ({report_url})")
            else:
                print(f"[OILFUND] {date_str}: official report exists but couldn't be parsed (image or format change) — needs manual entry")
                d += timedelta(days=1)
                continue
            subsidy = collection = net_impact = None  # unknown for the reset day itself
        else:
            balance = balance + prev_net_impact
            cash = cash - prev_subsidy
            if d == today and eppo_result:
                subsidy, collection, net_impact = eppo_result["subsidy"], eppo_result["collection"], eppo_result["net_impact"]
            else:
                subsidy = collection = net_impact = None  # no EPPO data for this in-between day

        runway = round(cash / subsidy, 2) if subsidy else None
        status = runway_status(runway, settings)
        new_rows.append([
            date_str, round(balance, 2), round(cash, 2),
            round(subsidy, 2) if subsidy is not None else "",
            round(collection, 2) if collection is not None else "",
            round(net_impact, 2) if net_impact is not None else "",
            runway if runway is not None else "", status,
        ])
        if subsidy is not None:
            prev_subsidy, prev_net_impact = subsidy, net_impact
        d += timedelta(days=1)

    sheets_append(tok, SHEET_ID, f"{TABS['ENTRY_OILFUND_SUSTAINABILITY']}!A1:H1", new_rows)
    print(f"[OILFUND] appended {len(new_rows)} rows")


# ============================================================
# MAIN
# ============================================================
def main():
    tok = get_token()
    today = datetime.now(TZ).date()

    # แต่ละแหล่งข้อมูลเป็นอิสระจากกัน — ถ้าแหล่งหนึ่งล้ม (เว็บเปลี่ยนฟอร์แมต, ยังไม่เผยแพร่ ฯลฯ)
    # ไม่ควรทำให้แหล่งอื่นที่ยังทำงานได้ปกติถูกข้ามไปด้วย แต่ยังต้องรายงานว่าล้มเหลว
    # (ไม่ใช่แค่ print แล้วให้ script จบแบบ exit code 0 เหมือนไม่มีอะไรผิดพลาด)
    failures = []

    eppo_result = None
    try:
        eppo_result = ingest_eppo(tok, today)
    except Exception as e:
        print(f"[EPPO] FAILED: {e}")
        failures.append("EPPO")

    try:
        ingest_mops(tok, today)
    except Exception as e:
        print(f"[MOPS] FAILED: {e}")
        failures.append("MOPS")

    try:
        ingest_oilfund(tok, today, eppo_result)
    except Exception as e:
        print(f"[OILFUND] FAILED: {e}")
        failures.append("OILFUND")

    try:
        ingest_feeds(tok)
    except Exception as e:
        print(f"[FEED] FAILED: {e}")
        failures.append("FEED")

    if failures:
        raise SystemExit(f"ingest.py: {', '.join(failures)} failed — see logs above")


if __name__ == "__main__":
    main()
