"""Shared Google Sheets auth/IO helpers used by ingest.py, scrape_futures.py and news.py."""
import os
import time
from datetime import datetime, timedelta

import jwt
import requests


class _http:
    """requests ที่มีเวลาหมดเสมอ : ไม่มี timeout = การเชื่อมต่อที่ค้างทำให้ workflow ค้างจนหมดเวลา (23/11/2026 รอบ 20:45 ค้าง 45 นาที)"""
    TIMEOUT = 60

    @staticmethod
    def _call(method, *a, **kw):
        kw.setdefault("timeout", _http.TIMEOUT)
        return getattr(requests, method)(*a, **kw)        # อ้างถึงตอนเรียก : เทสต์ที่ mock common.requests.get ยังใช้ได้

    get = staticmethod(lambda *a, **kw: _http._call("get", *a, **kw))
    post = staticmethod(lambda *a, **kw: _http._call("post", *a, **kw))
    put = staticmethod(lambda *a, **kw: _http._call("put", *a, **kw))

SHEET_ID = "1JNrYTJtmgpOGjdfhIdJKz15i8Jxp-u8r1UFAXuQRs8s"
OILBOT_SHEET_ID = "1rxd2vQJWZ0pfE1gpFGRJb3Bie0ubdEdQZg241sr6A4U"

# แผนที่ชื่อภายในสคริปต์ -> ชื่อแท็บจริงในชีท (ชื่อจริงมีตัวพิมพ์เล็ก/ใหญ่ปนกันและเว้นวรรค ไม่ตรงกับ
# ชื่อ GID ที่ main.py ตั้งไว้ภายใน อย่าลืมเช็คตรงนี้ก่อนถ้าเพิ่มแท็บใหม่)
TABS = {
    "ENTRY_NYMEX": "Entry_NYMEX",
    "ENTRY_WTI": "Entry_WTI",
    "ENTRY_MOPS": "Entry_MOPS",
    "ENTRY_EPPO": "Entry_Eppo",
    "SETTING": "Setting",
    "NATIONAL_CONSUMPTION_REF": "National Consumption Ref",
    "ENTRY_OILFUND_SUSTAINABILITY": "Entry_OilFund_Sustainability",
    "NEWS": "NEWS",
    # ฟีดสัญญาณตลาดที่คัดลอกมาจาก OIL BOT (ingest.py: ingest_feeds) และบันทึกผลคำแนะนำ (log_decisions.py)
    "FEED_INTRADAY": "Entry_Intraday",
    "FEED_HEADSUP": "Entry_HeadsUp",
    "FEED_FUND_NOTICE": "Entry_FundNotice",
    "FEED_MOPS_CLOSE": "Entry_MopsClose",
    "FEED_CRUDE": "Entry_Crude",                 # CrudeLog ของ OIL BOT (WTI/Brent ปิดตลาดจากกลุ่มไลน์) — ข้อมูลประกอบในการ์ด forecast
    "FEED_PRICES": "Entry_Prices",
    "DECISION_LOG": "DecisionLog",
    "DISPATCH_LOG": "DispatchLog",
    "OUTLOOK_LOG": "OutlookLog",
    "TAPREC_LOG": "TapRecLog",
    "NOON_SHADOW_LOG": "NoonShadowLog",   # รอบเที่ยงของดีเซลแบบเงา (log_noon.py)
    "RETAIL_LOG": "RetailLog",
    "FORECAST_CARD": "ForecastCardLog",
    "RETAIL_FC": "RetailFcLog",
    "LINE_TEST_LOG": "LineTestLog",     # บันทึกข้อความที่ส่งเข้าไลน์ส่วนตัว (ช่วงทดสอบ) กันส่งซ้ำ
}

TZ_NAME = "Asia/Bangkok"
SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
EXCEL_EPOCH = datetime(1899, 12, 30)


def get_token(scope=SHEETS_SCOPE):
    raw = os.environ["SA_PRIVATE_KEY"].strip()
    # SA_PRIVATE_KEY อาจเป็น PEM ดิบ หรือ JSON ทั้งไฟล์ของ service account key (ถ้าตั้ง secret
    # ด้วย `gh secret set ... < key.json` จะได้ JSON ทั้งก้อนมา) รองรับทั้งสองแบบ
    if raw.startswith("{"):
        import json as _json
        key_obj = _json.loads(raw)
        private_key = key_obj["private_key"]
        email = os.environ.get("SA_EMAIL") or key_obj["client_email"]
    else:
        private_key = raw.replace("\\n", "\n")
        email = os.environ["SA_EMAIL"]
    now = int(time.time())
    token_payload = {
        "iss": email, "scope": scope, "aud": "https://oauth2.googleapis.com/token",
        "iat": now, "exp": now + 3600,
    }
    assertion = jwt.encode(token_payload, private_key, algorithm="RS256")
    resp = _http.post("https://oauth2.googleapis.com/token", data={
        "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion,
    })
    resp.raise_for_status()
    return resp.json()["access_token"]


def sheets_get(tok, spreadsheet_id, rng):
    r = _http.get(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}/values/{requests.utils.quote(rng)}",
        params={"valueRenderOption": "UNFORMATTED_VALUE"},
        headers={"Authorization": f"Bearer {tok}"},
    )
    r.raise_for_status()
    return r.json().get("values", [])


def sheets_append(tok, spreadsheet_id, rng, rows):
    if not rows:
        return
    r = _http.post(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}/values/{requests.utils.quote(rng)}:append",
        params={"valueInputOption": "USER_ENTERED", "insertDataOption": "INSERT_ROWS"},
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        json={"values": rows},
    )
    r.raise_for_status()
    return r.json()


def sheets_update(tok, spreadsheet_id, rng, rows):
    """เขียนทับช่วงที่ระบุตรงๆ (ไม่ใช่เพิ่มแถวใหม่) — ใช้แก้แถวที่เขียนไว้แล้วแต่ค่าไม่ครบ"""
    r = _http.put(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}/values/{requests.utils.quote(rng)}",
        params={"valueInputOption": "USER_ENTERED"},
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        json={"values": rows},
    )
    r.raise_for_status()
    return r.json()


def col_to_dicts(rows):
    header = rows[0] if rows else []
    return [dict(zip(header, r + [None] * (len(header) - len(r)))) for r in rows[1:]]


def excel_serial_to_date(v):
    if isinstance(v, (int, float)):
        return (EXCEL_EPOCH + timedelta(days=int(v))).date()
    return None


def set_number_format(tok, spreadsheet_id, title, col_from, col_to, pattern="0.000"):
    """ตั้งรูปแบบตัวเลขให้คอลัมน์ (เลขคอลัมน์เริ่ม 0 ; col_to ไม่รวม) ตั้งแต่แถว 2 ลงไป — กันชีทแสดงทศนิยมเป็นวันเวลา (เช่น 0.348 → 1899-12-30 8:21)"""
    meta = _http.get(f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}",
                        params={"fields": "sheets.properties(sheetId,title)"}, headers={"Authorization": f"Bearer {tok}"})
    meta.raise_for_status()
    sid = next((sh["properties"]["sheetId"] for sh in meta.json().get("sheets", []) if sh["properties"]["title"] == title), None)
    if sid is None:
        return False
    r = _http.post(f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}:batchUpdate",
                      headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
                      json={"requests": [{"repeatCell": {
                          "range": {"sheetId": sid, "startRowIndex": 1, "startColumnIndex": col_from, "endColumnIndex": col_to},
                          "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": pattern}}},
                          "fields": "userEnteredFormat.numberFormat"}}]})
    r.raise_for_status()
    return True


def to_ts(v):
    """แปลงค่าจากชีทเป็น pandas.Timestamp (ไม่มี tz) — อ่านด้วย UNFORMATTED_VALUE วันที่/เวลาจะเป็นเลข serial ของ Sheets
    (เช่น 46317.5) ซึ่ง pd.Timestamp/to_datetime ตีเป็นนาโนวินาทีนับจากปี 1970 ทำให้ทุกเวลาเพี้ยนไปปี 1970 ; ข้อความวันที่ (เช่น '2026-10-22 15:45') แปลงตามปกติ ; ว่าง/แปลงไม่ได้ → NaT"""
    import pandas as pd
    if isinstance(v, bool) or v is None or v == "":
        return pd.NaT
    if isinstance(v, (int, float)):
        return pd.Timestamp(EXCEL_EPOCH + timedelta(days=float(v)))
    s = str(v).strip()
    try:
        return pd.Timestamp(EXCEL_EPOCH + timedelta(days=float(s)))
    except ValueError:
        pass
    return pd.to_datetime(s, errors="coerce")


def fmt_date_us(d):
    """เช่น 9/30/2026 — รูปแบบเดียวกับที่ใช้เขียนคอลัมน์ Date ในแท็บ Entry_* ทั้งหมด"""
    return d.strftime("%-m/%-d/%Y") if os.name != "nt" else d.strftime("%#m/%#d/%Y")


def ensure_tab(tok, spreadsheet_id, title):
    """สร้างแท็บถ้ายังไม่มี (idempotent)"""
    meta = _http.get(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}",
        params={"fields": "sheets.properties.title"}, headers={"Authorization": f"Bearer {tok}"})
    meta.raise_for_status()
    if any(sh["properties"]["title"] == title for sh in meta.json().get("sheets", [])):
        return False
    r = _http.post(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}:batchUpdate",
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        json={"requests": [{"addSheet": {"properties": {"title": title}}}]})
    r.raise_for_status()
    return True


def sheets_clear(tok, spreadsheet_id, rng):
    r = _http.post(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}/values/{requests.utils.quote(rng)}:clear",
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, json={})
    r.raise_for_status()


def sheets_replace_tab(tok, spreadsheet_id, title, rows):
    """เขียนทับทั้งแท็บ (แถวแรก = หัวคอลัมน์) — ใช้กับแท็บฟีดที่คัดลอกมาทั้งชุดทุกรอบ ไม่ต้องจัดการแถวซ้ำ"""
    ensure_tab(tok, spreadsheet_id, title)
    sheets_clear(tok, spreadsheet_id, f"{title}!A1:Z100000")
    if rows:
        sheets_update(tok, spreadsheet_id, f"{title}!A1", rows)


class SheetBatch:
    """รวมการเขียนทับหลายช่วงเป็นคำขอเดียว (values:batchUpdate) — กันโควตาเขียนของ Google Sheets (~60 ครั้ง/นาที) เมื่อเติมผลจริงหลายแถว
    ที่มา 30/11/2026 : ล้างผลจริงเพื่อคำนวณใหม่ ~800 แถว แล้วการเขียนทีละแถวโดน 429 ทุกตาราง"""
    CHUNK = 500

    def __init__(self, tok, spreadsheet_id):
        self.tok, self.sid, self.data = tok, spreadsheet_id, []

    def update(self, rng, rows):
        self.data.append({"range": rng, "values": rows})

    def flush(self):
        import time
        data, self.data = self.data, []
        for k in range(0, len(data), self.CHUNK):
            for attempt in range(4):
                r = _http.post(f"https://sheets.googleapis.com/v4/spreadsheets/{self.sid}/values:batchUpdate",
                               headers={"Authorization": f"Bearer {self.tok}", "Content-Type": "application/json"},
                               json={"valueInputOption": "USER_ENTERED", "data": data[k:k + self.CHUNK]})
                if r.status_code != 429 or attempt == 3:
                    break
                time.sleep(20 * (attempt + 1))
            r.raise_for_status()
        return len(data)
