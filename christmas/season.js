// One Christmas season, week by week. Week 0 starts on 1 September and week 13 ends on 9 December.
export const WEEKS = 14;
export const LOOK = 4; // weeks of sales you get to see before the second order

const sum = (list) => list.reduce((a, b) => a + b, 0);

/** Sell what people ask for, as long as there is stock. `later` arrives at the start of week `lands`. */
export function sell(wanted, first, later = 0, lands = WEEKS) {
  let stock = first;
  const sold = [];
  wanted.forEach((want, week) => {
    if (week === lands) stock += later;
    const n = Math.min(stock, want);
    stock -= n;
    sold.push(n);
  });
  if (lands >= WEEKS) stock += later;
  return { sold, left: stock, missed: sum(wanted) - sum(sold) };
}

/** Money made. Cost and what a leftover fetches are shares of the selling price. */
export function profit(price, run, cost, worth) {
  const units = sum(run.sold);
  return price * (units - cost * (units + run.left) + worth * run.left);
}

/**
 * The second order: after the first weeks, guess the rest of the season as the average of two views.
 * One says it will be like last year. The other scales up this year's first weeks by how the whole range sold last year.
 * `rest` is last year's sales after the first weeks, for every one unit sold in them, across the range.
 */
export function topUp(lastYear, seen, first, rest) {
  const early = sum(seen),
    guess = (sum(lastYear.slice(LOOK)) + early * rest) / 2;
  return Math.max(0, Math.round(guess - Math.max(0, first - early)));
}

export const RULES = {
  same: { name: "Order the same as last year", first: 1 },
  less: { name: "Play it safe, order 25% less", first: 0.75 },
  wait: { name: "Order half, then look after 4 weeks", first: 0.5, look: true },
};

/** Run one rule over many items and add it all up. */
export function season(items, rule, { rest, wait = 2, cost = 0.5, worth = 0.25 }) {
  const total = { wanted: 0, bought: 0, sold: 0, missed: 0, left: 0, profit: 0 };
  for (const it of items) {
    const want = sum(it.now);
    let first = Math.round(sum(it.last) * (rule.first ?? 0)),
      later = 0;
    if (rule.perfect) first = want;
    if (rule.look) later = topUp(it.last, sell(it.now.slice(0, LOOK), first).sold, first, rest);
    const run = sell(it.now, first, later, LOOK + wait);
    total.wanted += want;
    total.bought += first + later;
    total.sold += sum(run.sold);
    total.missed += run.missed;
    total.left += run.left;
    total.profit += profit(it.price, run, cost, worth);
  }
  return total;
}
