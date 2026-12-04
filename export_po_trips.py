"""
อ่านไฟล์ PO รายเดือน (Google Sheet) ทุกเดือน -> data/po_trips.csv (รายเที่ยว x ชนิด x ปลายทาง) + data/po_tabs.csv (สรุปรายแท็บ)

ใช้: python export_po_trips.py   (ต้องมี SA_EMAIL / SA_PRIVATE_KEY ; บัญชีบริการต้องเปิดไฟล์ PO ได้ ; อ่านอย่างเดียว ไม่เขียนชีท)
ไฟล์ที่ไม่ใช่ Google Sheet (เช่น .xlsx ที่อัปโหลดไว้) Sheets API อ่านไม่ได้ -> ข้ามและแจ้งในสรุป
ไฟล์เดือนปัจจุบันอ่านจาก Config!POSheetId ของชีท OIL BOT (ถูกอัปเดตอัตโนมัติทุกต้นเดือน) จึงไม่ต้องแก้ไฟล์นี้ทุกเดือน
"""
import csv
import os
import re
import time
from collections import defaultdict

import requests

from common import OILBOT_SHEET_ID, get_token, sheets_get
from po_trips import TAB_FIELDS, TRIP_FIELDS, UNALLOCATED, parse_tab_trips

# พ.ศ.-เดือน -> spreadsheetId (เป้าหมายของ shortcut ในโฟลเดอร์ PO) ; 2569-05 เป็น .xlsx อ่านไม่ได้จนกว่าจะแปลงเป็น Google Sheet
KNOWN_PO_FILES = {
    "2569-06": "1cqX8Vv1-jhWyy7r3Zn7IwF_y2VDTECThMcdgCmF7gRA",
    "2569-07": "1u82K6AMa6HP6UbhbYHoEQpOi09ccnrsgEmDSKyBJq3E",
    "2569-08": "1dfCSBFYBQfjsgL60LImY8EgKM6_gCCtzT8WU12I6mTM",
    "2569-09": "1mXK8f8xTJy_dDBQzFxP8HZw2y_E78bTef70c6J30qTA",
    "2569-10": "1Y7xIO-QzCLTgHsNQJz6HNnHaufXLZDgRQ-CQhvTBWoA",
    "2569-11": "1ks4_bwWBpF-2G6aPRTS5NIB34ADS28sNRArgxQrQzAs",
}
XLSX_ONLY = {"2569-05": "1AQ5nX1Vyiy-9MHd-cT2liHEgk7lNWgij"}
OUT_TRIPS, OUT_TABS, OUT_FILES = "data/po_trips.csv", "data/po_tabs.csv", "data/po_files_status.csv"
FILE_FIELDS = ["month", "spreadsheet_id", "status", "tabs", "trips"]


def api_get(tok, url, params, tries=5):
    for k in range(tries):
        r = requests.get(url, params=params, headers={"Authorization": f"Bearer {tok}"}, timeout=60)
        if r.status_code == 429 and k < tries - 1:
            time.sleep(20 * (k + 1))
            continue
        r.raise_for_status()
        return r.json()


def current_po_file(tok):
    """(label, id) ของไฟล์ PO เดือนปัจจุบันจาก Config!POSheetId ; อ่านไม่ได้ -> None"""
    sid = next((r[1] for r in sheets_get(tok, OILBOT_SHEET_ID, "Config!A1:B50") if len(r) > 1 and r[0] == "POSheetId"), None)
    if not sid:
        return None
    title = api_get(tok, f"https://sheets.googleapis.com/v4/spreadsheets/{sid}", {"fields": "properties.title"})["properties"]["title"]
    m = re.search(r"(\d{4})-(\d{2})", title)
    return (f"{m.group(1)}-{m.group(2)}", sid) if m else None


def read_file(tok, label, sid):
    meta = api_get(tok, f"https://sheets.googleapis.com/v4/spreadsheets/{sid}", {"fields": "sheets.properties.title"})
    tabs = [s["properties"]["title"] for s in meta["sheets"] if re.match(r"^\d{1,2}", s["properties"]["title"])]
    trips, summaries = [], []
    for i in range(0, len(tabs), 15):
        chunk = tabs[i:i + 15]
        data = api_get(tok, f"https://sheets.googleapis.com/v4/spreadsheets/{sid}/values:batchGet",
                       [("ranges", f"'{t}'!A1:Z200") for t in chunk] + [("valueRenderOption", "UNFORMATTED_VALUE")])
        for tab, vr in zip(chunk, data["valueRanges"]):
            t, s = parse_tab_trips(vr.get("values", []), label, tab)
            trips.extend(t)
            summaries.append(s)
    return trips, summaries


def write_csv(path, fields, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})


def main():
    tok = get_token()
    files = dict(KNOWN_PO_FILES)
    cur = current_po_file(tok)
    if cur:
        files[cur[0]] = cur[1]
    all_trips, all_tabs, skipped, status = [], [], [], []
    for label in sorted(files):
        try:
            t, s = read_file(tok, label, files[label])
        except requests.HTTPError as e:
            code = e.response.status_code if e.response is not None else "?"
            skipped.append((label, code))
            status.append({"month": label, "spreadsheet_id": files[label], "status": f"skipped: HTTP {code}", "tabs": 0, "trips": 0})
            continue
        all_trips.extend(t)
        all_tabs.extend(s)
        n_trips = len({(x["tab"], x["row"]) for x in t})
        status.append({"month": label, "spreadsheet_id": files[label], "status": "ok", "tabs": len(s), "trips": n_trips})
        print(f"[PO] {label}: {len(s)} แท็บวัน, {n_trips} เที่ยว")
    for label, sid in XLSX_ONLY.items():
        skipped.append((label, "xlsx"))
        status.append({"month": label, "spreadsheet_id": sid, "status": "skipped: xlsx (ไม่ใช่ Google Sheet)", "tabs": 0, "trips": 0})
    all_trips.sort(key=lambda r: (r["date"], r["tab"], r["row"], r["fuel"], r["dest"]))
    all_tabs.sort(key=lambda r: (r["month"], r["date"], r["tab"]))
    write_csv(OUT_TRIPS, TRIP_FIELDS, all_trips)
    write_csv(OUT_TABS, TAB_FIELDS, all_tabs)
    write_csv(OUT_FILES, FILE_FIELDS, sorted(status, key=lambda r: r["month"]))

    print(f"[PO] เขียน {OUT_TRIPS}: {len(all_trips)} แถว ; {OUT_TABS}: {len(all_tabs)} แท็บ")
    for label, why in skipped:
        print(f"[PO] ข้าม {label}: อ่านไม่ได้ ({why}) - ถ้าเป็น xlsx ให้เปิดด้วย Google Sheets แล้ว Save as Google Sheets จากนั้นใส่ id ใน KNOWN_PO_FILES")
    ex = [t for t in all_trips if not t["counts_as_purchase"]]
    print(f"[PO] แถวในแท็บ 'ไม่มีซื้อ' ที่ไม่นับเป็นการซื้อ: {len(ex)} แถว ({sum({(t['date'], t['row'], t['fuel']): t['purchased_l'] for t in ex}.values()):,.0f} ลิตร)")
    un = [t for t in all_trips if t["unallocated"] and t["counts_as_purchase"]]
    print(f"[PO] ลิตรที่ยังไม่ระบุปลายทาง: {sum(t['dest_l'] for t in un):,.0f} ลิตร ใน {len({(t['date'], t['tab'], t['row']) for t in un})} เที่ยว")
    for t in un[-15:]:
        print(f"      {t['date']} แท็บ {t['tab']} รถ {t['truck']} {t['fuel']} {t['dest_l']:,.0f} ลิตร")
    print(f"[PO] แท็บที่วันที่ A1 ไม่ตรงชื่อแท็บ: {[(s['month'], s['tab'], s['date_a1']) for s in all_tabs if s['date_conflict']][:20]}")
    st = defaultdict(float)
    for t in all_trips:
        if t["dest"] == "ยางตลาด" and t["counts_as_purchase"]:
            st[(t["month"], t["fuel"])] += t["dest_l"]
    for (m, f), v in sorted(st.items()):
        print(f"[PO] ยางตลาด {m} {f}: {v:,.0f} ลิตร")


if __name__ == "__main__":
    main()
