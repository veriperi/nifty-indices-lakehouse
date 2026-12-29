"""
Generate small synthetic 1-minute CSVs in the same format as the Kaggle files, including
deliberate defects (a duplicate row, a high<low row), for smoke-testing the pipeline
without the real dataset.

    python scripts/make_sample_data.py --out data/sample_source --days 40
    RAW_SOURCE_DIR=data/sample_source python -m src.ingestion.land_to_bronze
"""
import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

NAMES = ["NIFTY 50", "INDIA VIX", "NIFTY BANK", "NIFTY IT", "NIFTY FMCG", "NIFTY PHARMA", "NIFTY AUTO", "NIFTY METAL"]


def trading_days(n):
    d, out = date(2025, 1, 1), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/sample_source")
    ap.add_argument("--days", type=int, default=40)
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    random.seed(7)

    for name in NAMES:
        price = 15.0 if name == "INDIA VIX" else random.uniform(8000, 50000)
        rows = []
        for d in trading_days(args.days):
            t = datetime(d.year, d.month, d.day, 9, 15)
            for _ in range(376):  # 09:15 .. 15:30 inclusive
                o = price
                c = o * (1 + random.gauss(0, 0.0004))
                h, l = max(o, c) * 1.0002, min(o, c) * 0.9998
                rows.append([t.strftime("%Y-%m-%d %H:%M:%S"), round(o, 2), round(h, 2), round(l, 2), round(c, 2), 0])
                price, t = c, t + timedelta(minutes=1)
        rows.append(rows[10])  # exact duplicate row
        rows.append([rows[20][0], 100.0, 90.0, 95.0, 96.0, 0])  # high < low, same ts as another row
        with open(out / f"{name}_minute.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["date", "open", "high", "low", "close", "volume"])
            w.writerows(rows)
    print(f"Wrote {len(NAMES)} files to {out}")


if __name__ == "__main__":
    main()
