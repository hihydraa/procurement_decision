"""
ตัดสินการจัดซื้อรายวันของ ST ตามกติกาเดียวกับ dashboard ตัวอย่าง (4 คำถาม) -> data/st_purchase_log.csv (หนึ่งแถวต่อวัน)
  1 พรุ่งนี้ราคาขึ้นหรือลง (D) = ผลรวมถ่วงน้ำหนักตามสัดส่วนขาย 28 วัน ของ (ราคาปิดพรุ่งนี้ - ราคาปิดวันนี้) ของ DIESEL/G95/G91 (ราคาต่ำสุดตลาด)
  2 stock แต่ละชนิดพอขายกี่วัน (จากบัญชีสต็อกประมาณ)
  3 รอได้ไหม : ถ้าไม่ส่งรถวันนี้ พรุ่งนี้ทุกชนิดยังเหลือเกินขั้นต่ำ (min_stock_days x ยอดขายเฉลี่ย 14 วัน)
  4 ส่งรถดีไหม : ราคาขึ้น -> ส่งให้เต็มที่ถังรับได้ ; ราคาลงและรอได้ -> รอ ; ต้องส่ง -> ส่งแค่พอ
ส่งรถ = ลิตรที่ซื้อจากคลัง/jobber (วันโหลดตาม PO) ; ตั๋วปั๊มแสดงแยกและไม่นำมาตัดสิน (ซื้อเล็กๆ ที่ราคาของตัวเอง)
ค่าสมมติทั้งหมดอยู่ใน config/st/st_assumptions.csv (min_stock_days, truck_l, small_l, tank_capacity_l) ; เป็นค่าประมาณ
บาท = จังหวะ + ฝีมือซื้อ (ใช้ดูว่าพลาดตรงไหน ไม่ใช่กล่าวโทษ)
  จังหวะ  = (ราคาปิดพรุ่งนี้ - ราคาปิดวันนี้) x ลิตรที่ "เลือกได้" (ส่วนที่เกินขั้นต่ำที่จำเป็น) + โอกาสที่ไม่ได้ซื้อเมื่อราคาขึ้น
  ฝีมือซื้อ = (ราคาต่ำสุดตลาดวันนั้น - ราคา PO) x ลิตรที่ซื้อ (ราคา PO ไม่รวมค่าขนส่ง ; ค่าขนส่งแสดงแยก ไม่นำมารวม)
รถขายส่ง = เทรลเลอร์ truck_l เท่านั้น (คลังไกล) ; รถเล็ก small_l ใช้กับตั๋วปั๊มเท่านั้น (ไม่นำมาตัดสิน/ไม่นับเป็นสต็อกเดียวกัน)
ใช้: python judge_daily.py
"""
import csv
import math
import os

import pandas as pd

from depot_transport import canon_depot, fill_transport, rate_lookup
from st_stock import load_assumptions

FUELS = ["G95", "G91", "DIESEL"]            # B20 ไม่นำมาตัดสิน (สต็อกย้อนไม่น่าเชื่อถือ)
PO_FUEL = {"B7": "DIESEL", "G91": "G91", "G95": "G95"}
EPS = 0.02
OUT_FIELDS = ["date", "d_price", "cover_g95", "cover_g91", "cover_diesel", "can_wait", "wait_days", "low_fuel",
              "depot_l", "depot_detail", "ticket_l", "trips", "cls", "tag", "why", "thb", "thb_timing", "thb_exec", "thb_exec_tr", "transport_thb", "po_depot", "low_depot", "possible_l"]
FALLBACK = {"min_stock_days": 1.0, "truck_l": 42000.0, "small_l": 16000.0}
n0 = lambda v: f"{round(v):,}"


def assumption_defaults(a):
    for k, v in FALLBACK.items():
        a.setdefault(k, v)
    return a


def judge(pre, avg, close_today, close_next, weights, bought, a, paid=None, tr_adj=None, bench=None):
    """pre/avg/weights/bought = dict ตามชนิด ; close_* = dict ราคาปิด ; paid = {ชนิด: ราคา PO เฉลี่ย (ไม่รวมค่าขนส่ง)} ; tr_adj = {ชนิด: ค่าขนส่งคลังต่ำสุด - ค่าขนส่งคลังที่ซื้อ (บาท/ลิตร)} ; คืน dict ผลตัดสินของวันเดียว"""
    paid = paid or {}
    tr_adj = tr_adj or {}
    bench = bench or {}                      # ราคาฐานเทียบ "ฝีมือซื้อ" ต่อชนิด (ไม่มี -> ใช้ราคาต่ำสุดตลาดวันนี้)
    caps = {f: (a.get("tank") or a["ub"]).get(f, 0.0) for f in FUELS}   # ความจุถังจริง (ถ้ามี) ไม่งั้นใช้เพดานประมาณ
    minS = {f: a["min_stock_days"] * avg[f] for f in FUELS}
    cover = {f: pre[f] / avg[f] if avg[f] else float("nan") for f in FUELS}
    need = any(pre[f] - avg[f] < minS[f] for f in FUELS)
    waits = {f: max(0, math.floor((pre[f] - minS[f]) / avg[f])) if avg[f] else 99 for f in FUELS}
    low_fuel = min(FUELS, key=lambda f: waits[f])
    room = {f: max(0.0, caps[f] - pre[f]) for f in FUELS}
    roomT = sum(room.values())
    truck, small = a["truck_l"], a["small_l"]
    possible = math.floor(roomT / truck) * truck                     # ขายส่งไปคลังไกล ใช้เทรลเลอร์เท่านั้น
    need_t = sum(max(0.0, minS[f] + avg[f] - pre[f]) for f in FUELS)
    minimum = min(possible, math.ceil(need_t / truck) * truck) if need else 0
    Lt = sum(bought.values())
    ok = all(close_today.get(f) is not None and close_next.get(f) is not None for f in FUELS)
    D = sum(weights[f] * (close_next[f] - close_today[f]) for f in FUELS) if ok else None
    forced = min(Lt, minimum) if need else 0.0
    free_share = (Lt - forced) / Lt if Lt else 0.0
    t_timing = sum((close_next[f] - close_today[f]) * bought.get(f, 0.0) * free_share for f in FUELS) if ok else 0.0
    has_paid = lambda f: ok and bought.get(f, 0.0) and paid.get(f) is not None and not math.isnan(paid[f])
    # ฝีมือซื้อ เทียบราคาส่งถึงปั๊ม : (ต่ำสุดตลาด + ค่าขนส่งคลังต่ำสุด) - (ราคา PO + ค่าขนส่งคลังที่ซื้อ) = (ต่ำสุด - PO) + (ขนส่งต่ำสุด - ขนส่ง PO)
    t_exec_tr = sum(tr_adj.get(f, 0.0) * bought[f] for f in FUELS if has_paid(f))
    t_exec = sum((bench.get(f, close_today[f]) - paid[f]) * bought[f] for f in FUELS if has_paid(f)) + t_exec_tr
    cls, tag, why, thb = "mid", "– ราคาทรงตัว", "", 0.0
    if D is None:
        tag = "– ไม่มีราคาพรุ่งนี้"
    elif D > EPS:
        if Lt > 0 and Lt >= 0.9 * possible:
            cls, tag, thb = "good", "✓ ดี: ส่งรถก่อนราคาขึ้น", t_timing
            why = f"พรุ่งนี้ขึ้นเฉลี่ย {D:.2f} ฿ · ส่งรถ {n0(Lt)} ลิตรไว้ก่อนราคาขึ้น"
        elif Lt > 0:
            cls, tag, thb = "warn", "△ ส่งรถน้อยไป", t_timing - (possible - Lt) * D
            why = f"พรุ่งนี้ขึ้น {D:.2f} ฿ · ถังรับได้อีกราว {n0(possible - Lt)} ลิตร ถ้าส่งเพิ่มประหยัดอีก ~{n0((possible - Lt) * D)} บาท"
        elif possible > 0:
            cls, tag, thb = "bad", "✗ พลาด: ไม่ส่งรถก่อนราคาขึ้น", -possible * D
            cars = f"{math.floor(possible / truck)} เที่ยวเทรลเลอร์"
            why = f"พรุ่งนี้ขึ้น {D:.2f} ฿ · ถังรับได้ {cars} ({n0(possible)} ลิตร) ประหยัดได้ ~{n0(-thb)} บาท"
        else:
            tag, why = "– ถังรับรถไม่ได้", f"พรุ่งนี้ขึ้น {D:.2f} ฿ แต่ที่ว่างรวม {n0(roomT)} ลิตร ไม่พอ 1 เทรลเลอร์ ({n0(truck)})"
    elif D < -EPS:
        ad = -D
        if Lt > 0 and not need:
            cls, tag, thb = "warn", "△ ส่งรถเร็วไป: รอได้", t_timing
            why = f"พรุ่งนี้ลง {ad:.2f} ฿ และทุกชนิดรอได้ {waits[low_fuel]} วัน ถ้ารอประหยัด ~{n0(-thb)} บาท"
        elif Lt > 0 and Lt > minimum + 1000:
            cls, tag, thb = "warn", "△ ต้องส่ง แต่ส่งมากไป", t_timing
            why = f"{low_fuel} ใกล้ขั้นต่ำ ต้องส่ง แต่พรุ่งนี้ลง {ad:.2f} ฿ เทรลเลอร์ {n0(minimum)} ลิตรพอ (เกิน {n0(Lt - minimum)} เสีย ~{n0(-thb)} บาท)"
        elif Lt > 0:
            cls, tag = "good", "✓ จำเป็นต้องส่ง (ส่งแค่พอ)"
            why = f"{low_fuel} ไม่พอรอถึงพรุ่งนี้ จึงต้องส่งแม้ราคาจะลง {ad:.2f} ฿"
        elif need:
            cls, tag, thb = "bad", "✗ ต้องส่งแต่ไม่ส่ง: เสี่ยงขาดของ", 0.0
            why = f"พรุ่งนี้ลง {ad:.2f} ฿ แต่ {low_fuel} เหลือ {cover[low_fuel]:.2f} วันขาย ต่ำกว่าขั้นต่ำ ต้องส่งอย่างน้อย {n0(minimum)} ลิตร (เทรลเลอร์)"
        else:
            cls, tag, why = "good", "✓ ดี: รอ", f"พรุ่งนี้ลง {ad:.2f} ฿ · ไม่ส่งรถวันนี้ถูกต้อง"
    else:
        why = f"ราคาพรุ่งนี้ต่างไม่ถึง {EPS} ฿ " + ("ส่งวันไหนก็ใกล้เคียงกัน" if Lt else "ไม่ส่งก็ไม่เสียอะไร")
    if need and possible == 0 and Lt == 0:
        cls, tag, thb = "warn", "△ ต้องซื้อ แต่ถังรับเทรลเลอร์ไม่ได้", 0.0
        why = f"{low_fuel} เหลือ {cover[low_fuel]:.2f} วันขาย แต่ที่ว่างรวม {n0(roomT)} ลิตร ไม่พอ 1 เทรลเลอร์ ({n0(truck)}) ต้องพึ่งตั๋วปั๊ม/รอ"
    transport = sum(bought.get(f, 0.0) * (a.get("transport", {}).get(f, 0.0)) for f in FUELS)
    total = thb + t_exec
    return {"d_price": None if D is None else round(D, 3), "cover": cover, "can_wait": not need, "wait_days": waits[low_fuel],
            "low_fuel": low_fuel, "cls": cls, "tag": tag, "why": why, "thb": round(total), "thb_timing": round(thb),
            "thb_exec": round(t_exec), "thb_exec_tr": round(t_exec_tr), "possible_l": possible}


def pick_bench(day_px, transport, d, jobbers, fuel):
    """ฐานเทียบของชนิดหนึ่ง ณ วัน d : ราคาของ jobber ที่สาขาซื้อ ณ คลังที่รู้ค่าขนส่งไปยางตลาด เลือกราคา+ค่าขนส่ง (ส่งถึงปั๊ม) ต่ำสุด
    คืน (ราคา, ค่าขนส่ง, ชื่อคลัง, exact|warehouse) หรือ None ถ้าไม่มีคลังที่เทียบได้"""
    if day_px is None or transport is None or not len(transport):
        return None
    best = None
    for r in day_px[(day_px.fuel == fuel) & day_px.jobber.isin(jobbers)].itertuples():
        rate, kind = rate_lookup(transport, r.depot_key, d, "ยางตลาด")
        if rate is None:
            continue
        cand = (r.price + rate, 0 if kind == "exact" else 1, r.price, rate, r.depot_key, kind)
        if best is None or cand[:2] < best[:2]:
            best = cand
    return None if best is None else best[2:]


def fmt_low(names):
    """คลังต่ำสุดต่อชนิด : ชื่อเดียวกันทุกชนิด -> แสดงครั้งเดียว ; ต่างกัน -> 'G95 x · G91 y · DIESEL z'"""
    if not names:
        return ""
    if len(set(names.values())) == 1:
        return next(iter(names.values()))
    return " · ".join(f"{'ดีเซล' if f == 'DIESEL' else f} {n}" for f, n in names.items())


def build(sales, stock, po, prices, a, transport=None, depot_px=None):
    a = assumption_defaults(a)
    s = sales.assign(date=pd.to_datetime(sales["date"])).groupby(["date", "fuel"]).liters.sum().unstack().reindex(columns=FUELS).fillna(0)
    s = s.reindex(pd.date_range(s.index.min(), s.index.max())).fillna(0)
    st = stock.assign(date=pd.to_datetime(stock["date"])).set_index(["date", "fuel"]).opening_est
    px = prices.pivot(index="date", columns="fuel", values="close_price")
    px.index = pd.to_datetime(px.index)
    low = {}
    if {"close_provider", "close_warehouse"} <= set(prices.columns):          # คลังที่เสนอราคาต่ำสุด ณ ราคาปิดของวัน
        for r in prices.fillna("").itertuples():
            f = "DIESEL" if r.fuel == "B7" else r.fuel
            low[(pd.Timestamp(r.date), f)] = (str(getattr(r, "close_jobber", "")).strip(), str(r.close_provider).strip(), str(r.close_warehouse).strip())
    p = po[(po.dest == "ยางตลาด") & po.counts_as_purchase.astype(bool) & ~po.unallocated.astype(bool)].copy()
    for c in ("price", "transport", "depot"):
        if c not in p.columns:
            p[c] = float("nan")
    if transport is not None and len(transport) and {"depot", "dest", "date"} <= set(p.columns):
        p["transport"] = fill_transport(p, transport)            # PO ที่ไม่ระบุค่าขนส่ง -> ใช้อัตราล่าสุดของคลังนั้นจากตาราง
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
        paid, trans = {}, {}
        for f in FUELS:
            x = depot[(depot.f == f) & depot.price.notna()]
            paid[f] = float((x.price * x.dest_l).sum() / x.dest_l.sum()) if x.dest_l.sum() else None
            y = depot[(depot.f == f) & depot.transport.notna()]
            trans[f] = float((y.transport * y.dest_l).sum() / y.dest_l.sum()) if y.dest_l.sum() else 0.0
        a["transport"] = trans
        adj, low_names, bench = {}, {}, {}
        jobbers = [x.strip() for x in str(a.get("benchmark_jobber", "ต้องบุญ")).split("|") if x.strip()]
        day_px = depot_px[depot_px.date == d.date().isoformat()] if depot_px is not None and len(depot_px) else None
        for f in FUELS:
            pb = pick_bench(day_px, transport, d, jobbers, f)
            if pb:                                    # ฐาน = คลังของ jobber สาขาที่ส่งถึงปั๊มถูกที่สุด
                bench[f] = pb[0]
                low_names[f] = pb[2] + ("*" if pb[3] == "warehouse" else "")
                if bought[f]:
                    adj[f] = pb[1] - trans[f]
                continue
            who = low.get((d, f))                     # ไม่มีข้อมูลรายคลัง -> ใช้ราคาต่ำสุดตลาดรวม (ไม่ใช่ฐานที่เทียบได้จริง)
            if not who:
                continue
            key = canon_depot(f"{who[1]} {who[2]}")
            rate, kind = rate_lookup(transport, key, d, "ยางตลาด") if transport is not None and len(transport) else (None, None)
            low_names[f] = "ตลาดรวม: " + key + ("" if who[0] in ("", "ต้องบุญ") else f" ({who[0]})") + {"exact": "", "warehouse": "*"}.get(kind, "?")
            if bought[f] and rate is not None:
                adj[f] = rate - trans[f]
        j = judge({f: float(st[(d, f)]) for f in FUELS}, avg, {f: px.at[d, f] if f in px.columns else None for f in FUELS},
                  {f: px.at[nxt, f] if f in px.columns else None for f in FUELS}, w, bought, a, paid, adj, bench)
        trips = int(depot.drop_duplicates(["tab", "row"]).shape[0]) if len(depot) else 0
        rows.append({"date": d.date().isoformat(), "d_price": j["d_price"],
                     "cover_g95": round(j["cover"]["G95"], 2), "cover_g91": round(j["cover"]["G91"], 2), "cover_diesel": round(j["cover"]["DIESEL"], 2),
                     "can_wait": int(j["can_wait"]), "wait_days": j["wait_days"], "low_fuel": j["low_fuel"],
                     "depot_l": round(sum(bought.values())), "depot_detail": " + ".join(f"{f} {n0(v)}" for f, v in bought.items() if v),
                     "ticket_l": round(float(day[day.ticket].dest_l.sum())), "trips": trips,
                     "cls": j["cls"], "tag": j["tag"], "why": j["why"], "thb": j["thb"], "thb_timing": j["thb_timing"], "thb_exec": j["thb_exec"], "thb_exec_tr": j["thb_exec_tr"],
                     "transport_thb": round(sum(bought[f] * trans[f] for f in FUELS)),
                     "po_depot": " + ".join(dict.fromkeys(canon_depot(x) for x in depot.depot.dropna())),
                     "low_depot": fmt_low(low_names), "possible_l": round(j["possible_l"])})
    return pd.DataFrame(rows, columns=OUT_FIELDS)


def main():
    a = load_assumptions("config/st/st_assumptions.csv")
    df = build(pd.read_csv("data/st_sales_daily.csv"), pd.read_csv("data/st_stock_daily.csv"), pd.read_csv("data/po_trips.csv"),
               pd.read_csv("data/market_daily_close.csv"), a, pd.read_csv("data/depot_transport.csv"),
               pd.read_csv("data/depot_daily_close.csv") if os.path.exists("data/depot_daily_close.csv") else None)
    df.to_csv("data/st_purchase_log.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    print(f"[JUDGE] {len(df)} วัน ; ", df.cls.value_counts().to_dict() if len(df) else "ไม่มีวันที่ตัดสินได้ (ยังไม่มีราคาปิด?)")


if __name__ == "__main__":
    main()
