"""Work out both Christmases and pack the page into one file: python -m christmas.build"""

import base64
import csv
import json
from collections import defaultdict
from datetime import date
from pathlib import Path

HERE = Path(__file__).parent
PAGE = HERE.parent / "docs" / "christmas" / "index.html"
WEEKS, LOOK = 14, 4
ENOUGH = 200  # units sold last Christmas for an item to be worth planning


def week(day):
    """Weeks from 1 September. The last two days join week 13."""
    return min(WEEKS - 1, (day - date(day.year, 9, 1)).days // 7)


def results():
    names, units, pounds = {}, defaultdict(lambda: [0] * WEEKS), defaultdict(float)
    with open(HERE / "christmas_sales.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            day = date.fromisoformat(r["date"])
            names[r["code"]] = r["name"]
            if (9, 1) <= (day.month, day.day) <= (12, 9) and day.year > 2009:
                units[day.year, r["code"]][week(day)] += int(r["units"])
                pounds[day.year, r["code"]] += float(r["pounds"])
    total = {y: [sum(units[y, c][w] for c in names) for w in range(WEEKS)] for y in (2010, 2011)}
    items = [
        {
            "code": c,
            "name": names[c],
            "last": units[2010, c],
            "now": units[2011, c],
            "price": round(pounds[2011, c] / sum(units[2011, c]), 2),
        }
        for c in names
        if sum(units[2010, c]) >= ENOUGH and sum(units[2011, c])
    ]
    items.sort(key=lambda i: (-sum(i["last"]), i["code"]))
    fresh = [c for c in names if sum(units[2011, c]) and not sum(units[2010, c])]
    gone = [c for c in names if sum(units[2010, c]) and not sum(units[2011, c])]
    early = sum(sum(i["last"][:LOOK]) for i in items)
    late = sum(sum(i["last"][LOOK:]) for i in items)
    return {
        "weeks": total,
        "items": items,
        "rest": round(late / early, 4),
        "fresh": [len(fresh), sum(sum(units[2011, c]) for c in fresh)],
        "gone": [len(gone), sum(sum(units[2010, c]) for c in gone)],
    }


def page(text):
    def font(name):
        return base64.b64encode((HERE / "page" / name).read_bytes()).decode()

    code = (HERE / "season.js").read_text(encoding="utf-8").replace("export ", "")
    script = (HERE / "page" / "page.js").read_text(encoding="utf-8")
    script = "\n".join(line for line in script.splitlines() if not line.startswith("import "))
    html = (HERE / "page" / "source.html").read_text(encoding="utf-8")
    html = html.replace("@@SHOW@@", font("show.woff2")).replace("@@TEXT@@", font("text.woff2"))
    return html.replace("@@CODE@@", code + script).replace("@@DATA@@", text)


def main():
    data = results()
    text = json.dumps(data, separators=(",", ":"))
    (HERE / "results.json").write_text(text + "\n", encoding="utf-8")
    PAGE.parent.mkdir(exist_ok=True)
    PAGE.write_text(page(text), encoding="utf-8")
    print(len(data["items"]), "items;", {y: sum(w) for y, w in data["weeks"].items()})


if __name__ == "__main__":
    main()
