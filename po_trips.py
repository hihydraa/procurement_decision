"""
PO รายวัน (Google Sheet "PO 2569-MM") -> ตารางรายเที่ยว x ชนิด x ปลายทาง (ลิตรที่ส่งแต่ละปลายทางจริง)

ต่างจาก po_parse.parse_tab ที่เก็บปลายทางเป็นข้อความรวม ("ยางตลาด+กระนวน") ไฟล์นี้แยกลิตรต่อปลายทาง
เพื่อใช้ทำบัญชีสต็อกของแต่ละปลายทาง (เช่น ยางตลาด) ใช้ตัวช่วยของ po_parse (num, g, depot_list) ไม่แก้ของเดิม

กติกาที่ตั้งใจให้ "ไม่เดา" (พบจากข้อมูลจริง ธ.ค. 2569):
  1. วันที่ของแท็บ = เลขวันจากชื่อแท็บ (เช่น "04" -> วันที่ 4) ; เทียบกับวันที่ในเซลล์ A1 ถ้าไม่ตรงกัน
     ตั้ง date_conflict=True ไม่ทิ้งแถว (แท็บ "04" เดือน ธ.ค. มี A1 เป็น 03/12 แต่หมายเหตุบอกโหลดหลังเที่ยงคืน)
  2. ลิตรที่ซื้อแต่ไม่ได้กรอกให้ปลายทางครบ -> แถวแยก dest="(ยังไม่ระบุปลายทาง)" unallocated=True
     (ลิตรรวมทุกแถวต่อเที่ยว/ชนิดจึงเท่ากับลิตรที่ซื้อเสมอ) ; กรอกเกิน -> over_allocated=True
  3. ชื่อแท็บมีคำว่า "ไม่มีซื้อ" = วันนั้นไม่มีการซื้อทั้งบริษัท (ผู้ใช้ยืนยัน) แม้ในแท็บยังมีบล็อกที่กรอกค้างไว้
     -> เก็บแถวไว้ใน CSV แต่ counts_as_purchase=False (ไม่นับเป็นการซื้อ/ไม่เข้าบัญชีสต็อก)
  4. ไม่เก็บชื่อคนขับและทะเบียนรถ (ข้อมูลส่วนบุคคล ไม่จำเป็นต่อการวิเคราะห์) เก็บแค่เบอร์รถ
"""
import re
from datetime import date

from po_parse import DESTS, FUEL_COLS, depot_list, g, num

UNALLOCATED = "(ยังไม่ระบุปลายทาง)"
FREIGHT_RE = re.compile(r"ค่าขนส่ง\s*([0-9]+(?:\.[0-9]+)?)")
TRIP_FIELDS = ["date", "date_a1", "date_conflict", "month", "tab", "tab_label", "counts_as_purchase", "row", "source_kind", "jobber", "seller",
               "truck", "depot", "provider", "fuel", "purchased_l", "dest", "dest_l", "price", "transport",
               "unallocated", "over_allocated", "list_price", "price_note", "change_note"]
TAB_FIELDS = ["month", "tab", "date", "date_a1", "date_conflict", "tab_label", "trips", "liters", "unallocated_l", "excluded_l"]


def a1_date(rows):
    """วันที่จากเซลล์ A1 'วันที่ 08/11/2569' (พ.ศ.) ; ไม่มี/อ่านไม่ได้ -> None"""
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", str(g(rows, 0, 0)))
    if not m:
        return None
    try:
        return date(int(m.group(3)) - 543, int(m.group(2)), int(m.group(1)))
    except ValueError:
        return None


def resolve_date(rows, month_label: str, tab: str):
    """(วันที่ที่ใช้, วันที่ใน A1, ขัดกันไหม) ; วันที่ที่ใช้ = วันจากชื่อแท็บ + เดือนของไฟล์ ; ไม่ได้ -> ใช้ A1"""
    a1 = a1_date(rows)
    try:
        y, mo = month_label.split("-")
        d = date(int(y) - 543, int(mo), int(re.match(r"\d{1,2}", tab).group()))
    except (ValueError, AttributeError):
        d = None
    if d is None:
        return a1, a1, False
    return d, a1, (a1 is not None and a1 != d)


def _freight(rows, i):
    m = FREIGHT_RE.search(str(g(rows, i, 12)))
    return float(m.group(1)) if m else None


def parse_tab_trips(rows, month_label: str, tab: str):
    """-> (trips, summary). trips = แถวรายเที่ยว x ชนิด x ปลายทาง ; summary = สรุปแท็บ (ใช้ตรวจวันที่/แท็บว่าง)"""
    d, a1, conflict = resolve_date(rows, month_label, tab)
    label = "ไม่มีซื้อ" if "ไม่มีซื้อ" in tab else ""
    trips, n_blocks = [], 0
    if d is not None:
        for r in range(len(rows)):
            if str(g(rows, r, 2)).strip() != "จำนวนลิตร":
                continue
            liters = [num(g(rows, r, 3 + k)) for k in range(5)]
            if not any(liters):
                continue
            n_blocks += 1
            price = [num(g(rows, r + 1, 3 + k)) for k in range(5)]
            seller = [str(g(rows, r - 1, 3 + k)).strip() for k in range(5)]
            lst = depot_list(rows, r)
            dests = []
            for i in range(r + 3, r + 7):
                name = str(g(rows, i, 2)).strip()
                if name in DESTS:
                    dests.append((name, [num(g(rows, i, 3 + k)) for k in range(5)], _freight(rows, i)))
            jobber, depot = str(g(rows, r, 0)).strip(), str(g(rows, r + 2, 0)).strip()
            base = {"date": d.isoformat(), "date_a1": a1.isoformat() if a1 else "", "date_conflict": conflict,
                    "month": month_label, "tab": tab, "tab_label": label, "counts_as_purchase": not label, "row": r + 1,
                    "source_kind": "ตั๋วปั๊ม" if "ตั๋วปั๊ม" in jobber + depot else "คลัง/jobber",
                    "jobber": jobber, "depot": depot, "truck": str(g(rows, r, 1)).strip(),
                    "provider": str(g(rows, r + 1, 14)).strip(), "price_note": str(g(rows, r, 12)).strip(),
                    "change_note": str(g(rows, r, 14)).strip()}
            for k, fuel in enumerate(FUEL_COLS):
                total = liters[k]
                if not total:
                    continue
                alloc = [(n, ls[k], fr) for n, ls, fr in dests if ls[k]]
                rest = total - sum(a[1] for a in alloc)
                row_base = dict(base, seller=seller[k], fuel=fuel, purchased_l=total, price=price[k], list_price=lst.get(fuel),
                                over_allocated=rest < -0.5)
                for n, lit, fr in alloc:
                    trips.append(dict(row_base, dest=n, dest_l=lit, transport=fr, unallocated=False))
                if rest > 0.5 or not alloc:
                    trips.append(dict(row_base, dest=UNALLOCATED, dest_l=rest if alloc else total, transport=None, unallocated=True))
    summary = {"month": month_label, "tab": tab, "date": d.isoformat() if d else "", "date_a1": a1.isoformat() if a1 else "",
               "date_conflict": conflict, "tab_label": label, "trips": n_blocks,
               "liters": sum({(t["row"], t["fuel"]): t["purchased_l"] for t in trips if t["counts_as_purchase"]}.values()),
               "unallocated_l": sum(t["dest_l"] for t in trips if t["unallocated"] and t["counts_as_purchase"]),
               "excluded_l": sum({(t["row"], t["fuel"]): t["purchased_l"] for t in trips if not t["counts_as_purchase"]}.values())}
    return trips, summary
