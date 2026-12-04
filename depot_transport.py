"""
ตารางค่าขนส่งต่อคลัง (บาท/ลิตร) -> data/depot_transport.csv
ที่มา : PO เป็นหลัก (หมายเหตุ "ค่าขนส่ง x.xx" ของแต่ละปลายทางในใบ PO) ; ค่าขนส่งปรับตามราคาดีเซลบ่อย จึงเก็บเป็นประวัติรายวัน
        หนึ่งแถว = ปลายทาง(สาขา) x คลัง x วัน PO (ค่าขนส่งต่างกันตามปลายทาง) : rate_typical = อัตราที่พบบ่อยสุดของวันนั้น (เสมอกัน -> ค่ากลาง) , min/max = ช่วงอัตราที่พบ
        (คลังเดียวกันวันเดียวกันอาจต่างกันตามรถ/ผู้ขนส่ง เช่น 0.63 กับ 0.75)
แก้/เพิ่มเองได้ที่ config/st/depot_transport_manual.csv (dest,depot,effective_from,rate_thb_per_l,note) : มีผลตั้งแต่วันนั้นเป็นต้นไป ; ค่ามือชนะ PO ถ้าวันเดียวกัน
ใช้ : python depot_transport.py ; ในโค้ดใช้ rate_on(table, depot, date, dest="ยางตลาด") = อัตราล่าสุดที่รู้ ณ วันนั้น (ไม่มีก่อนหน้า -> ค่าแรกสุดของคลัง)
  PO ที่ไม่ได้ระบุค่าขนส่ง จะถูกเติมจากตารางนี้ (fill_transport)
ชื่อคลังเก็บตามที่เขียนใน PO (เช่น "IR นครหลวง" กับ "ไออาร์ นครหลวง" แยกแถวกัน) ; ถ้าอยากรวมให้ใส่ค่ามือทั้งสองชื่อ
"""
import csv
import os

import pandas as pd

OUT_FIELDS = ["dest", "depot", "date", "rate_typical", "rate_min", "rate_max", "trips", "source"]
MANUAL = "config/st/depot_transport_manual.csv"


def from_po(po):
    """po = DataFrame po_trips ; คืนตารางค่าขนส่งรายคลัง x วัน จาก PO (ทุกปลายทางที่มีค่าขนส่ง)"""
    cols = {"dest", "depot", "date", "transport", "unallocated"}
    if not len(po) or not cols <= set(po.columns):
        return pd.DataFrame(columns=OUT_FIELDS)
    p = po[po.transport.notna() & po.depot.notna() & ~po.unallocated.astype(bool)].copy()
    p["depot"] = p.depot.astype(str).str.replace(r"[\u200b\u200c\u200d\ufeff]", "", regex=True).str.strip()   # ตัวอักษรล่องหนในชื่อคลังจาก PO
    p["date"] = pd.to_datetime(p["date"]).dt.date.astype(str)
    p["rate"] = p.transport.astype(float).round(3)
    keys = [c for c in ("tab", "row", "dest", "depot", "rate") if c in p.columns]
    p = p.drop_duplicates(keys)                          # PO หนึ่งเที่ยวมีหลายชนิด/ปลายทาง ไม่นับซ้ำ
    out = []
    for (dest, depot, d), g in p.groupby(["dest", "depot", "date"]):
        vc = g.rate.value_counts()
        top = vc[vc == vc.max()].index
        out.append({"dest": dest, "depot": depot, "date": d, "rate_typical": round(float(pd.Series(top).median()), 3), "rate_min": float(g.rate.min()),
                    "rate_max": float(g.rate.max()), "trips": int(len(g)), "source": "PO"})
    return pd.DataFrame(out, columns=OUT_FIELDS).sort_values(["dest", "depot", "date"]).reset_index(drop=True)


def with_manual(table, manual):
    """รวมค่ามือ ; แถวมือชนะแถว PO ที่ depot+date เดียวกัน"""
    if manual is None or not len(manual):
        return table
    d = pd.to_datetime(manual["effective_from"]).dt.date.astype(str)
    r = manual["rate_thb_per_l"].astype(float)
    m = pd.DataFrame({"dest": manual["dest"].astype(str).str.strip(), "depot": manual["depot"].astype(str).str.strip(), "date": d, "rate_typical": r, "rate_min": r, "rate_max": r,
                      "trips": 0, "source": "manual"})
    keep = ~table.set_index(["dest", "depot", "date"]).index.isin(m.set_index(["dest", "depot", "date"]).index)
    return pd.concat([table[keep], m]).sort_values(["dest", "depot", "date"]).reset_index(drop=True)[OUT_FIELDS]


def rate_on(table, depot, date, dest="ยางตลาด"):
    """อัตราค่าขนส่งล่าสุดที่รู้ของคลัง ณ วันนั้น ; ไม่มีคลังนี้ -> None"""
    t = table[(table.depot == depot) & (table.dest == dest)]
    if not len(t):
        return None
    d = pd.Timestamp(date).date().isoformat()
    before = t[t.date <= d].sort_values("date", kind="stable")
    row = before.iloc[-1] if len(before) else t.sort_values("date", kind="stable").iloc[0]
    return float(row.rate_typical)


def fill_transport(po, table):
    """เติม transport ที่ว่างใน PO จากตาราง (ตามคลัง+วันที่) ; คืน Series"""
    def f(r):
        if pd.notna(r.transport):
            return r.transport
        v = rate_on(table, r.depot, r.date, r.dest)
        return float("nan") if v is None else v
    return po.apply(f, axis=1)


def main():
    po = pd.read_csv("data/po_trips.csv")
    manual = pd.read_csv(MANUAL) if os.path.exists(MANUAL) else None
    t = with_manual(from_po(po), manual)
    t.to_csv("data/depot_transport.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    print(f"[TRANSPORT] {t.dest.nunique()} ปลายทาง {t.depot.nunique()} คลัง {len(t)} แถว (ค่ามือ {int((t.source == 'manual').sum())})")


if __name__ == "__main__":
    main()
