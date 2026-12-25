"""Cut the two-year sales file down to the Christmas items: python -m christmas.prepare 2009-2010.csv 2010-2011.csv

The two files are the yearly sheets of "Online Retail II" (UCI Machine Learning Repository, CC BY 4.0) saved as CSV.
"""

import csv
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).parent
XMAS = re.compile(r"XMAS|CHRISTMAS|CHRISMAS|ADVENT|SANTA|REINDEER|SNOW|RUDOLPH|BAUBLE")


def rows(first, second):
    """Every line once. The sheets overlap for the first nine days of December 2010, so take those from the second."""
    for path, until in ((first, datetime(2010, 12, 1)), (second, datetime.max)):
        with open(path, encoding="utf-8", errors="replace", newline="") as f:
            for r in csv.DictReader(f):
                when = datetime.strptime(r["InvoiceDate"], "%m/%d/%Y %H:%M")
                if when < until:
                    yield r, when


def main(first, second):
    names, sold, back = defaultdict(Counter), [], Counter()
    for r, when in rows(first, second):
        code, units, price = r["StockCode"].strip().upper(), int(r["Quantity"]), float(r["Price"])
        if r["Invoice"].startswith("C"):
            back[r["Customer ID"], code, -units] += 1
        elif units > 0 and price > 0:
            names[code][r["Description"].strip().upper()] += 1
            sold.append((when, code, units, price, r["Customer ID"]))

    name = {c: n.most_common(1)[0][0] for c, n in names.items()}
    keep = {c for c, n in name.items() if XMAS.search(n)}
    days = defaultdict(lambda: [0, 0.0])
    dropped = 0
    # An order that was cancelled in full was never really demand: drop it, latest first.
    for when, code, units, price, who in sorted(sold, reverse=True):
        if back[who, code, units]:
            back[who, code, units] -= 1
            dropped += code in keep
        elif code in keep:
            day = days[code, when.date().isoformat()]
            day[0] += units
            day[1] += units * price
    with open(HERE / "christmas_sales.csv", "w", encoding="utf-8", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["code", "name", "date", "units", "pounds"])
        for (code, date), (units, pounds) in sorted(days.items()):
            out.writerow([code, name[code], date, units, f"{pounds:.2f}"])
    print(len(sold), "lines sold;", len(keep), "Christmas items;", dropped, "cancelled lines dropped;", len(days), "rows")


if __name__ == "__main__":
    main(*sys.argv[1:3])
