"""
ตัดสินการจัดซื้อรายวันของ ST ตามกติกาเดียวกับ dashboard ตัวอย่าง (4 คำถาม) -> data/st_purchase_log.csv (หนึ่งแถวต่อวัน)
  1 พรุ่งนี้ราคาขึ้นหรือลง (D) = ผลรวมถ่วงน้ำหนักตามสัดส่วนขาย 28 วัน ของ (ราคาปิดพรุ่งนี้ - ราคาปิดวันนี้) ของ DIESEL/G95/G91 (ราคาต่ำสุดตลาด)
  2 stock แต่ละชนิดพอขายกี่วัน (จากบัญชีสต็อกประมาณ)
  3 รอได้ไหม : ถ้าไม่ส่งรถวันนี้ พรุ่งนี้ทุกชนิดยังเหลือเกินขั้นต่ำ (min_stock_days x ยอดขายเฉลี่ย 14 วัน)
  4 ส่งรถดีไหม : ราคาขึ้น -> ส่งให้เต็มที่ถังรับได้ ; ราคาลงและรอได้ -> รอ ; ต้องส่ง -> ส่งแค่พอ
ส่งรถ = ลิตรที่ซื้อจากคลัง/jobber (วันโหลดตาม PO) ; ตั๋วปั๊มแสดงแยกและไม่นำมาตัดสิน (ซื้อเล็กๆ ที่ราคาของตัวเอง)
ค่าสมมติทั้งหมดอยู่ใน config/st/st_assumptions.csv (min_stock_days, truck_l, small_l, tank_capacity_l) ; เป็นค่าประมาณ
บาท = ได้/เสียเทียบกับถ้ารู้ราคาพรุ่งนี้ (ใช้ดูว่าพลาดตรงไหน ไม่ใช่กล่าวโทษ)
ใช้: python judge_daily.py
"""
import csv
import math

import pandas as pd

from st_stock import load_assumptions

FUELS = ["G95", "G91", "DIESEL"]            # B20 ไม่นำมาตัดสิน (สต็อกย้อนไม่น่าเชื่อถือ)
PO_FUEL = {"B7": "DIESEL", "G91": "G91", "G95": "G95"}
EPS = 0.02
OUT_FIELDS = ["date", "d_price", "cover_g95", "cover_g91", "cover_diesel", "can_wait", "wait_days", "low_fuel",
              "depot_l", "depot_detail", "ticket_l", "trips", "cls", "tag", "why", "thb", "possible_l"]
FALLBACK = {"min_stock_days": 1.0, "truck_l": 42000.0, "small_l": 16000.0}
n0 = lambda v: f"{round(v):,}"


def assumption_defaults(a):
    for k, v in FALLBACK.items():
        a.setdefault(k, v)
    return a


def judge(pre, avg, close_today, close_next, weights, bought, a):
    """pre/avg/weights/bought = dict ตามชนิด ; close_* = dict ราคาปิด ; คืน dict ผลตัดสินของวันเดียว"""
    caps = {f: (a.get("tank") or a["ub"]).get(f, 0.0) for f in FUELS}   # ความจุถังจริง (ถ้ามี) ไม่งั้นใช้เพดานประมาณ
    minS = {f: a["min_stock_days"] * avg[f] for f in FUELS}
    cover = {f: pre[f] / avg[f] if avg[f] else float("nan") for f in FUELS}
    need = any(pre[f] - avg[f] < minS[f] for f in FUELS)
    waits = {f: max(0, math.floor((pre[f] - minS[f]) / avg[f])) if avg[f] else 99 for f in FUELS}
    low_fuel = min(FUELS, key=lambda f: waits[f])
    room = {f: max(0.0, caps[f] - pre[f]) for f in FUELS}
    roomT = sum(room.values())
    truck, small = a["truck_l"], a["small_l"]
    possible = math.floor(roomT / truck) * truck or (small if roomT >= small else 0)
    need_t = sum(max(0.0, minS[f] + avg[f] - pre[f]) for f in FUELS)
    minimum = min(math.floor(roomT / 1000) * 1000, max(small, math.ceil(need_t / 1000) * 1000)) if need else 0
    Lt = sum(bought.values())
    ok = all(close_today.get(f) is not None and close_next.get(f) is not None for f in FUELS)
    D = sum(weights[f] * (close_next[f] - close_today[f]) for f in FUELS) if ok else None
    cls, tag, why, thb = "mid", "– ราคาทรงตัว", "", 0.0
    if D is None:
        tag = "– ไม่มีราคาพรุ่งนี้"
    elif D > EPS:
        if Lt > 0 and Lt >= 0.9 * possible:
            cls, tag, thb = "good", "✓ ดี: ส่งรถก่อนราคาขึ้น", Lt * D
            why = f"พรุ่งนี้ขึ้นเฉลี่ย {D:.2f} ฿ · ส่งรถ {n0(Lt)} ลิตรไว้ก่อน ประหยัด ~{n0(thb)} บาท"
        elif Lt > 0:
            cls, tag, thb = "warn", "△ ส่งรถน้อยไป", -(possible - Lt) * D
            why = f"พรุ่งนี้ขึ้น {D:.2f} ฿ · ถังรับได้อีกราว {n0(possible - Lt)} ลิตร ถ้าส่งเพิ่มประหยัดอีก ~{n0(-thb)} บาท"
        elif possible > 0:
            cls, tag, thb = "bad", "✗ พลาด: ไม่ส่งรถก่อนราคาขึ้น", -possible * D
            cars = f"{math.floor(possible / truck)} คันใหญ่" if possible >= truck else "รถเล็ก 1 คัน"
            why = f"พรุ่งนี้ขึ้น {D:.2f} ฿ · ถังรับได้ {cars} ({n0(possible)} ลิตร) ประหยัดได้ ~{n0(-thb)} บาท"
        else:
            tag, why = "– ถังรับรถไม่ได้", f"พรุ่งนี้ขึ้น {D:.2f} ฿ แต่ที่ว่างรวม {n0(roomT)} ลิตร ไม่พอรถเล็ก"
    elif D < -EPS:
        ad = -D
        if Lt > 0 and not need:
            cls, tag, thb = "warn", "△ ส่งรถเร็วไป: รอได้", -Lt * ad
            why = f"พรุ่งนี้ลง {ad:.2f} ฿ และทุกชนิดรอได้ {waits[low_fuel]} วัน ถ้ารอประหยัด ~{n0(-thb)} บาท"
        elif Lt > 0 and Lt > minimum + 1000:
            cls, tag, thb = "warn", "△ ต้องส่ง แต่ส่งมากไป", -(Lt - minimum) * ad
            why = f"{low_fuel} ใกล้ขั้นต่ำ ต้องส่ง แต่พรุ่งนี้ลง {ad:.2f} ฿ รถเล็ก {n0(minimum)} ลิตรพอ (เกิน {n0(Lt - minimum)} เสีย ~{n0(-thb)} บาท)"
        elif Lt > 0:
            cls, tag = "good", "✓ จำเป็นต้องส่ง (ส่งแค่พอ)"
            why = f"{low_fuel} ไม่พอรอถึงพรุ่งนี้ จึงต้องส่งแม้ราคาจะลง {ad:.2f} ฿"
        elif need:
            cls, tag, thb = "bad", "✗ ต้องส่งแต่ไม่ส่ง: เสี่ยงขาดของ", 0.0
            why = f"พรุ่งนี้ลง {ad:.2f} ฿ แต่ {low_fuel} เหลือ {cover[low_fuel]:.2f} วันขาย ต่ำกว่าขั้นต่ำ ต้องส่งอย่างน้อยรถเล็ก ({n0(minimum)} ลิตร)"
        else:
            cls, tag, why = "good", "✓ ดี: รอ", f"พรุ่งนี้ลง {ad:.2f} ฿ · ไม่ส่งรถวันนี้ถูกต้อง"
    else:
        why = f"ราคาพรุ่งนี้ต่างไม่ถึง {EPS} ฿ " + ("ส่งวันไหนก็ใกล้เคียงกัน" if Lt else "ไม่ส่งก็ไม่เสียอะไร")
    return {"d_price": None if D is None else round(D, 3), "cover": cover, "can_wait": not need, "wait_days": waits[low_fuel],
            "low_fuel": low_fuel, "cls": cls, "tag": tag, "why": why, "thb": round(thb), "possible_l": possible}


def build(sales, stock, po, prices, a):
    a = assumption_defaults(a)
    s = sales.assign(date=pd.to_datetime(sales["date"])).groupby(["date", "fuel"]).liters.sum().unstack().reindex(columns=FUELS).fillna(0)
    s = s.reindex(pd.date_range(s.index.min(), s.index.max())).fillna(0)
    st = stock.assign(date=pd.to_datetime(stock["date"])).set_index(["date", "fuel"]).opening_est
    px = prices.pivot(index="date", columns="fuel", values="close_price")
    px.index = pd.to_datetime(px.index)
    p = po[(po.dest == "ยางตลาด") & po.counts_as_purchase.astype(bool) & ~po.unallocated.astype(bool)].copy()
    p["f"] = p.fuel.map(PO_FUEL)
    p = p.dropna(subset=["f"])
    p["date"] = pd.to_datetime(p["date"])
    p["ticket"] = p.source_kind.astype(str).str.contains("ตั๋ว")
    rows = []
    for d in s.index:
        nxt = d + pd.Timedelta(days=1)
        if nxt > s.index.max() or (d, "G95") not in st.index or d not in px.index or nxt not in px.index:
            continue
        hist = s.loc[:d - pd.Timedelta(days=1)].tail(14)
        if len(hist) < 7:
            continue
        avg = {f: float(hist[f].mean()) + (a["internal"].get("DIESEL_mid", 0.0) if f == "DIESEL" else 0.0) for f in FUELS}
        w28 = s.loc[:d - pd.Timedelta(days=1)].tail(28).sum()
        w = {f: float(w28[f] / w28.sum()) for f in FUELS}
        day = p[p.date == d]
        depot = day[~day.ticket]
        bought = {f: float(depot[depot.f == f].dest_l.sum()) for f in FUELS}
        j = judge({f: float(st[(d, f)]) for f in FUELS}, avg, {f: px.at[d, f] if f in px.columns else None for f in FUELS},
                  {f: px.at[nxt, f] if f in px.columns else None for f in FUELS}, w, bought, a)
        trips = int(depot.drop_duplicates(["tab", "row"]).shape[0]) if len(depot) else 0
        rows.append({"date": d.date().isoformat(), "d_price": j["d_price"],
                     "cover_g95": round(j["cover"]["G95"], 2), "cover_g91": round(j["cover"]["G91"], 2), "cover_diesel": round(j["cover"]["DIESEL"], 2),
                     "can_wait": int(j["can_wait"]), "wait_days": j["wait_days"], "low_fuel": j["low_fuel"],
                     "depot_l": round(sum(bought.values())), "depot_detail": " + ".join(f"{f} {n0(v)}" for f, v in bought.items() if v),
                     "ticket_l": round(float(day[day.ticket].dest_l.sum())), "trips": trips,
                     "cls": j["cls"], "tag": j["tag"], "why": j["why"], "thb": j["thb"], "possible_l": round(j["possible_l"])})
    return pd.DataFrame(rows, columns=OUT_FIELDS)


def main():
    a = load_assumptions("config/st/st_assumptions.csv")
    df = build(pd.read_csv("data/st_sales_daily.csv"), pd.read_csv("data/st_stock_daily.csv"), pd.read_csv("data/po_trips.csv"),
               pd.read_csv("data/market_daily_close.csv"), a)
    df.to_csv("data/st_purchase_log.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    print(f"[JUDGE] {len(df)} วัน ; ", df.cls.value_counts().to_dict() if len(df) else "ไม่มีวันที่ตัดสินได้ (ยังไม่มีราคาปิด?)")


if __name__ == "__main__":
    main()
