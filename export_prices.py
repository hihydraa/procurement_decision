"""
ราคาปิดรายวันของตลาด (ราคาต่ำสุดต่อชนิด) จากแท็บ DailyLowestPrice ของชีท OIL BOT -> data/market_daily_close.csv
หนึ่งแถว = วัน x ชนิด ; ราคาปิด = ระเบียนล่าสุดของวันนั้น (ตาม computed_at) ; B7 -> DIESEL
ใช้: python export_prices.py   (ต้องมี SA_EMAIL / SA_PRIVATE_KEY ; อ่านอย่างเดียว)
ข้อจำกัด : แท็บเริ่ม 23 ก.ย. 2569 ; เป็นราคาต่ำสุดของตลาด (ทุกคลัง/ผู้ให้บริการ) ไม่ใช่ราคาของคลังที่ ST ซื้อจริง ; วันที่ไม่มีระเบียนจะขาด
"""
import csv
from datetime import date, timedelta

FUEL_MAP = {"B7": "DIESEL", "G91": "G91", "G95": "G95", "B20": "B20", "E20": "E20"}
OUT_FIELDS = ["date", "fuel", "close_price", "day_low", "day_high", "records", "close_jobber", "close_provider", "close_warehouse"]
EPOCH = date(1899, 12, 30)


def norm_date(v):
    if isinstance(v, (int, float)):
        return (EPOCH + timedelta(days=int(round(v)))).isoformat()
    s = str(v or "").strip()
    return s[:10] if len(s) >= 10 and s[4] == "-" and s[7] == "-" else None


def daily_close(rows):
    """rows = list of dict (หัวคอลัมน์ date, fuel_type, min_price, computed_at) -> list ของแถวผลลัพธ์"""
    best = {}
    for r in rows:
        d, f = norm_date(r.get("date")), FUEL_MAP.get(str(r.get("fuel_type") or "").strip())
        try:
            p = float(r.get("min_price"))
        except (TypeError, ValueError):
            continue
        if not d or not f:
            continue
        key = (d, f)
        ts = str(r.get("computed_at") or "")
        b = best.setdefault(key, {"ts": "", "close": None, "lo": p, "hi": p, "n": 0, "who": ("", "", "")})
        b["n"] += 1
        b["lo"], b["hi"] = min(b["lo"], p), max(b["hi"], p)
        if b["close"] is None or ts >= b["ts"]:
            b["ts"], b["close"] = ts, p
            b["who"] = tuple(str(r.get(k) or "").strip() for k in ("jobber", "provider", "warehouse_name"))   # คลังที่เสนอราคาต่ำสุด ณ ระเบียนปิดวัน
    return [{"date": d, "fuel": f, "close_price": round(b["close"], 3), "day_low": round(b["lo"], 3),
             "day_high": round(b["hi"], 3), "records": b["n"], "close_jobber": b["who"][0], "close_provider": b["who"][1],
             "close_warehouse": b["who"][2]} for (d, f), b in sorted(best.items())]


def main(out="data/market_daily_close.csv"):
    from common import OILBOT_SHEET_ID, col_to_dicts, get_token, sheets_get
    rows = col_to_dicts(sheets_get(get_token(), OILBOT_SHEET_ID, "DailyLowestPrice!A1:J20000"))
    res = daily_close(rows)
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=OUT_FIELDS)
        w.writeheader()
        w.writerows(res)
    days = sorted({r["date"] for r in res})
    print(f"[PRICES] อ่าน {len(rows)} ระเบียน -> {len(res)} แถว ช่วง {days[0] if days else '-'} .. {days[-1] if days else '-'} ({len(days)} วัน)")


if __name__ == "__main__":
    main()
