"""Check the Christmas buying page: the figures by a second route, and the season against hand-worked cases."""

import csv
import json
import shutil
import subprocess
import unittest
from collections import Counter
from pathlib import Path

from christmas import build

HERE = Path(__file__).resolve().parents[1] / "christmas"
SAVED = json.loads((HERE / "results.json").read_text(encoding="utf-8"))


def node(script):
    run = subprocess.run(
        ["node", "--input-type=module", "-e", script], cwd=HERE, capture_output=True, text=True, check=True
    )
    return json.loads(run.stdout)


def python_season(first_share, look, wait, cost=0.5, worth=0.25):
    """The same season worked out one unit of time at a time, written apart from season.js."""
    money = missed = left = 0
    for item in SAVED["items"]:
        last, now = item["last"], item["now"]
        first = int(sum(last) * first_share + 0.5)
        extra = 0
        if look:
            early = min(first, sum(now[:4]))
            guess = 0.5 * sum(last[4:]) + 0.5 * early * SAVED["rest"]
            extra = max(0, int(guess - (first - early) + 0.5))
        shelf = first
        for week in range(14):
            if extra and week == 4 + wait:
                shelf += extra
            gone = min(shelf, now[week])
            missed += now[week] - gone
            shelf -= gone
            money += gone * item["price"]
        left += shelf
        money += item["price"] * (worth * shelf - cost * (first + extra))
    return [round(money), missed, left]


class Christmas(unittest.TestCase):
    def test_figures_from_the_sales_file(self):
        units = Counter()
        with open(HERE / "christmas_sales.csv", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r["date"][:4] in ("2010", "2011") and "09-01" <= r["date"][5:] <= "12-09":
                    units[r["code"], r["date"][:4]] += int(r["units"])
        codes = {c for c, _ in units}
        want = {c for c in codes if units[c, "2010"] >= 200 and units[c, "2011"]}
        self.assertEqual({i["code"] for i in SAVED["items"]}, want)
        for i in SAVED["items"]:
            self.assertEqual(sum(i["last"]), units[i["code"], "2010"])
            self.assertEqual(sum(i["now"]), units[i["code"], "2011"])
        for year in ("2010", "2011"):
            self.assertEqual(sum(SAVED["weeks"][year]), sum(units[c, year] for c in codes))
        new = [c for c in codes if units[c, "2011"] and not units[c, "2010"]]
        self.assertEqual(SAVED["fresh"][0], len(new))

    @unittest.skipUnless(shutil.which("node"), "needs Node")
    def test_selling_by_hand(self):
        out = node("""
          import { profit, sell, topUp } from "./season.js";
          const week = (...n) => [...n, ...Array(14 - n.length).fill(0)];
          console.log(JSON.stringify({
            short: sell(week(5, 5, 5), 12),
            saved: sell(week(5, 5, 5), 7, 10, 2),
            over: sell(week(1), 10),
            money: profit(2, sell(week(1), 10), 0.5, 0.25),
            more: topUp(week(10, 10, 10, 10, 60), [20, 20, 20, 20], 100, 1.5),
          }));
        """)
        self.assertEqual([out["short"]["missed"], out["short"]["left"]], [3, 0])
        self.assertEqual([out["saved"]["missed"], out["saved"]["left"]], [3, 5])
        self.assertEqual(out["over"]["left"], 9)
        self.assertAlmostEqual(out["money"], 2 * (1 - 5 + 0.25 * 9))
        self.assertEqual(out["more"], (60 + 120) / 2 - 20)

    @unittest.skipUnless(shutil.which("node"), "needs Node")
    def test_rules_agree_with_a_separate_version(self):
        out = node("""
          import { readFileSync } from "node:fs";
          import { RULES, season } from "./season.js";
          const D = JSON.parse(readFileSync("results.json"));
          const run = (r, wait) => { const t = season(D.items, r, { rest: D.rest, wait }); return [Math.round(t.profit), t.missed, t.left]; };
          console.log(JSON.stringify({ same: run(RULES.same), less: run(RULES.less), wait: run(RULES.wait), late: run(RULES.wait, 8), best: run({ perfect: true }) }));
        """)
        self.assertEqual(out["same"], python_season(1, False, 2))
        self.assertEqual(out["less"], python_season(0.75, False, 2))
        self.assertEqual(out["wait"], python_season(0.5, True, 2))
        self.assertEqual(out["late"], python_season(0.5, True, 8))
        self.assertGreater(out["wait"][0], out["same"][0])
        self.assertGreater(out["best"][0], out["wait"][0])

    def test_saved_results_and_page_are_current(self):
        self.assertEqual(json.loads(json.dumps(build.results())), SAVED)
        text = json.dumps(SAVED, separators=(",", ":"))
        self.assertEqual(build.page(text), build.PAGE.read_text(encoding="utf-8"), "run python -m christmas.build")


if __name__ == "__main__":
    unittest.main()
