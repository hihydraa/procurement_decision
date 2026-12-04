"""
รายงาน POS "สรุปยอดขาย-รับชำระเงิน (แสดงรายการสินค้า)" (xlsx รายสัปดาห์ใน demand/ST/) -> ยอดขายรายวัน x ช่องทาง x ชนิดน้ำมัน (ลิตร)

ใช้: python pos_daily.py [--dir demand/ST] [--channels config/st/st_channels.csv] [--out data/st_sales_daily.csv]

โครงสร้างไฟล์ต้นทาง: แถวหัวช่องทาง ("B5 : หน้าปั๊มสามทอง") -> แถวเอกสาร (เลขที่เอกสาร วันที่ ลูกค้า ...) -> แถว "รายการสินค้า" -> รายการสินค้า (ชื่อ ราคา จำนวน=ลิตร)
กติกา: นับทุกประเภทเอกสารที่มีรายการน้ำมัน (SRA/SRB/SIA/SIB) ; ตัดแถวที่ไม่ใช่น้ำมัน (ส่วนลดท้ายบิล น้ำยา ฯลฯ) ;
       เลขที่เอกสารซ้ำข้ามไฟล์ (ไฟล์ช่วงวันที่ซ้อนกัน) นับครั้งเดียว โดยเก็บจากไฟล์ที่ช่วงวันที่เริ่มก่อน
ชนิด: DIESEL = DS/DS-S/DS-M/DSCX/DKC/PDSCX (รวมพาวเวอร์ดีเซล) ; B20 ; G91 ; G95
"""
import argparse
import csv
import glob
import os
import re
from collections import defaultdict
from datetime import date, datetime, timedelta

import openpyxl

FIELDS = ["date", "channel", "zone", "fuel", "liters", "docs"]


def fuel_of(product: str):
    p = str(product).strip().upper()
    if p.startswith("B20"):
        return "B20"
    if p.startswith("G95"):
        return "G95"
    if p.startswith("G91"):
        return "G91"
    if re.match(r"^(DS|DSCX|DKC|PDSCX)\b", p) or p.startswith(("DS-", "DS ", "PDSCX")):
        return "DIESEL"
    return None


def to_num(v):
    try:
        return float(str(v).replace(",", "").strip())
    except ValueError:
        return None


def file_range(ws):
    for i, r in enumerate(ws.iter_rows(values_only=True)):
        if i > 6:
            break
        c = next((x for x in r if isinstance(x, str) and x.startswith("วันที่ :")), None)
        if c:
            m = re.findall(r"(\d{2})/(\d{2})/(\d{4})", c)
            if len(m) == 2:
                return tuple(date(int(y), int(mo), int(d)) for d, mo, y in m)
    return None


def parse_file(path):
    """-> (range, [ (docno, date, channel_code, fuel, liters) ])"""
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    ws = wb.worksheets[0]
    rng = file_range(ws)
    chan = doc = mode = None
    out = []
    for r in ws.iter_rows(values_only=True):
        v = [c for c in r if c is not None and c != ""]
        if not v:
            continue
        a = v[0]
        if isinstance(a, int) and len(v) >= 3 and isinstance(v[1], str):
            try:
                doc = (v[1], datetime.strptime(str(v[2])[:10], "%d/%m/%Y").date())
            except ValueError:
                doc = None
            mode = "doc"
        elif a == "รายการสินค้า":
            mode = "item"
        elif a == "วันที่เอกสาร":
            mode = "pay"
        elif len(v) == 1 and isinstance(a, str):
            m = re.match(r"^([AB]\d+)\b", a.strip())
            if m:
                chan, mode = m.group(1), None
        elif mode == "item" and doc and chan and isinstance(a, str) and len(v) >= 3:
            f, q = fuel_of(a), to_num(v[2])
            if f and q is not None and q != 0:
                out.append((doc[0], doc[1], chan, f, q))
    return rng, out


def build_daily(paths, zones):
    """-> (rows, report). เอกสารซ้ำข้ามไฟล์นับครั้งเดียว (ไฟล์ที่ช่วงเริ่มก่อนชนะ)"""
    parsed = []
    for p in paths:
        rng, items = parse_file(p)
        parsed.append((rng[0] if rng else date.max, os.path.basename(p), rng, items))
    parsed.sort(key=lambda x: (x[0], x[1]))
    owner, liters, docs = {}, defaultdict(float), defaultdict(set)
    dup_docs, unknown = set(), set()
    for _, name, _, items in parsed:
        for docno, d, ch, f, q in items:
            if owner.setdefault(docno, name) != name:
                dup_docs.add(docno)
                continue
            if ch not in zones:
                unknown.add(ch)
            liters[(d, ch, f)] += q
            docs[(d, ch, f)].add(docno)
    rows = [{"date": d.isoformat(), "channel": ch, "zone": zones.get(ch, "unknown"), "fuel": f, "liters": round(q, 2),
             "docs": len(docs[(d, ch, f)])} for (d, ch, f), q in sorted(liters.items())]
    days = {r["date"] for r in rows}
    first, last = (min(days), max(days)) if days else (None, None)
    missing = []
    if first:
        d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
        missing = [(d0 + timedelta(i)).isoformat() for i in range((d1 - d0).days + 1) if (d0 + timedelta(i)).isoformat() not in days]
    return rows, {"files": len(paths), "first": first, "last": last, "missing_days": missing,
                  "dup_docs_skipped": len(dup_docs), "unknown_channels": sorted(unknown)}


def load_zones(path):
    with open(path, encoding="utf-8") as f:
        return {r["pos_code"]: r["zone"] for r in csv.DictReader(f)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="demand/ST")
    ap.add_argument("--channels", default="config/st/st_channels.csv")
    ap.add_argument("--out", default="data/st_sales_daily.csv")
    a = ap.parse_args()
    paths = sorted(glob.glob(os.path.join(a.dir, "*.xlsx")))
    rows, rep = build_daily(paths, load_zones(a.channels))
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"[POS] {rep['files']} ไฟล์ -> {a.out}: {len(rows)} แถว ช่วง {rep['first']} .. {rep['last']}")
    print(f"[POS] วันที่ขาด: {rep['missing_days'] or 'ไม่มี'} ; เอกสารซ้ำข้ามไฟล์ที่ข้าม: {rep['dup_docs_skipped']} ; ช่องทางที่ไม่รู้จัก: {rep['unknown_channels'] or 'ไม่มี'}")
    tot = defaultdict(float)
    for r in rows:
        tot[r["fuel"]] += r["liters"]
    print("[POS] รวมทั้งช่วง (ลิตร): " + ", ".join(f"{k} {v:,.0f}" for k, v in sorted(tot.items())))


if __name__ == "__main__":
    main()
