import { LOOK, RULES, WEEKS, profit, season, sell, topUp } from "./season.js";
const $ = (id) => document.getElementById(id),
  add = (l) => l.reduce((a, b) => a + b, 0),
  num = (n) => Math.round(n).toLocaleString("en-GB"),
  cash = (n) => (n < 0 ? "−£" : "£") + num(Math.abs(n)),
  many = (n, one) => `${n} ${one}${n === 1 ? "" : "s"}`,
  nice = (s) => (s[0] + s.slice(1).toLowerCase()).replace(/christmas/g, "Christmas").replace(/santa/g, "Santa").replace(/xmas/g, "Xmas").replace(/scandinavian/g, "Scandinavian").replace(/\b3d\b/i, "3D"),
  C = { berry: "#a50f35", pink: "#f2a7ba", pine: "#0d4b3c", ink: "#2d0610", sun: "#ffb81c" };

// block-printed paper: fir trees, stars and parcels
{
  const cell = (i) => {
    const x = i * 96;
    return [
      `<path d="M${x + 48} 10l26 34h-14l20 30H${x + 16}l20-30H${x + 22}z" fill="#ffd0dc"/><path d="M${x + 42} 74h12v22H${x + 42}z" fill="#ffd0dc"/>`,
      `<path d="M${x + 48} 14l9 22 23 9-23 9-9 23-9-23-23-9 23-9z" fill="#ffb81c"/>`,
      `<path d="M${x + 18} 40h60v56H${x + 18}z" fill="#0d4b3c"/><path d="M${x + 42} 40h12v56H${x + 42}z" fill="#ffd0dc"/><path d="M${x + 48} 40c-24-6-26-26-12-26 8 0 12 14 12 26 0-12 4-26 12-26 14 0 12 20-12 26z" fill="#ffd0dc"/>`,
    ][i % 3];
  };
  $("paper").innerHTML = Array.from({ length: 40 }, (_, i) => cell(i)).join("");
}

/* ---------- the game ---------- */
const COST = 0.5,
  WORTH = 0.25,
  LAND = LOOK + 2;
let stage = 0,
  hand = [];
const shelf = D.items.slice(0, 40).filter((i) => i.price >= 0.3);
function deal() {
  // two items that grew and four that did not, in a fresh order each time
  const mix = (l) => l.map((v) => [Math.random(), v]).sort((a, b) => a[0] - b[0]).map((v) => v[1]),
    up = mix(shelf.filter((i) => add(i.now) > add(i.last))),
    down = mix(shelf.filter((i) => add(i.now) <= add(i.last)));
  hand = mix([...up.slice(0, 2), ...down.slice(0, 4)]).map((it) => ({ it, first: add(it.last), later: 0 }));
  stage = 0;
  $("result").innerHTML = "";
  draw();
}
function bars(c, h) {
  const d = Math.min(2, devicePixelRatio || 1),
    w = c.clientWidth,
    H = 96;
  c.width = w * d;
  c.height = H * d;
  const g = c.getContext("2d");
  g.scale(d, d);
  const seen = [0, LOOK, WEEKS][stage],
    top = Math.max(...h.it.last, ...h.it.now.slice(0, seen), 1),
    step = w / WEEKS;
  for (let i = 0; i < WEEKS; i++) {
    const a = (h.it.last[i] / top) * (H - 6),
      b = (h.it.now[i] / top) * (H - 6);
    g.fillStyle = C.pink;
    g.fillRect(i * step + 1, H - a, step - 3, a);
    if (i < seen) {
      const got = stage === 2 ? (h.run.sold[i] / top) * (H - 6) : b;
      g.fillStyle = C.berry;
      if (b > got) {
        g.strokeStyle = C.berry;
        g.lineWidth = 2;
        g.strokeRect(i * step + step * 0.28, H - b + 1, step * 0.44, b - got);
      }
      g.fillRect(i * step + step * 0.28, H - got, step * 0.44, got);
    }
  }
  c.setAttribute("aria-label", `Weekly sales. Last Christmas ${h.it.last.join(", ")}.${seen ? ` This year ${h.it.now.slice(0, seen).join(", ")}.` : ""}`);
}
const verdict = (h) => {
  const { missed, left } = h.run,
    want = add(h.it.now);
  if (missed > want * 0.1) return `<span class="short">Sold out. ${num(missed)} more would have sold.</span>`;
  if (left > (h.first + h.later) * 0.1) return `<span class="over">${num(left)} left over.</span>`;
  return `<span class="good">Spot on.</span>`;
};
function draw() {
  $("tags").innerHTML = hand
    .map((h, k) => {
      const was = add(h.it.last),
        early = add(h.it.now.slice(0, LOOK));
      return `<div class="tag"><h3>${nice(h.it.name)}</h3><canvas></canvas>
${stage === 0 ? `<small>Sold ${num(was)} last Christmas at about ${h.it.price < 1 ? Math.round(h.it.price * 100) + "p" : "£" + h.it.price.toFixed(2)}</small><div class="n" id="n${k}">${num(h.first)}</div><input type="range" aria-label="Units of ${nice(h.it.name)} to order" data-k="${k}" min="0" max="${Math.ceil((was * 3) / 10) * 10}" step="10" value="${h.first}">` : ""}
${stage === 1 ? `<small>Sold ${num(early)} in four weeks, against ${num(add(h.it.last.slice(0, LOOK)))} last year. ${num(Math.max(0, h.first - early))} left.</small><div class="n" id="n${k}">+${num(h.later)}</div><input type="range" aria-label="Extra units of ${nice(h.it.name)}" data-k="${k}" min="0" max="${Math.ceil((was * 3) / 10) * 10}" step="10" value="${h.later}">` : ""}
${stage === 2 ? `<small>You bought ${num(h.first + h.later)}. People wanted ${num(add(h.it.now))}.</small><p class="end">${verdict(h)}</p>` : ""}</div>`;
    })
    .join("");
  document.querySelectorAll(".tag canvas").forEach((c, k) => bars(c, hand[k]));
  $("how").textContent = [
    "Six real items. Pale bars show how each one sold last Christmas, week by week. Set how many of each to buy.",
    "Four weeks have gone by. Red bars show this year’s sales so far. Order more if you want it. It lands in two weeks.",
    "That’s Christmas done. Red outlines are sales you missed because the shelf was empty.",
  ][stage];
  $("go").textContent = ["Open the shop", "Send the order and finish the season", "Try six more"][stage];
}
$("tags").oninput = (e) => {
  const k = e.target.dataset.k,
    v = +e.target.value;
  hand[k][stage ? "later" : "first"] = v;
  $("n" + k).textContent = (stage ? "+" : "") + num(v);
};
$("go").onclick = () => {
  if (stage === 2) return deal();
  stage++;
  if (stage === 2) {
    for (const h of hand) h.run = sell(h.it.now, h.first, h.later, LAND);
    const mine = hand.reduce((s, h) => s + profit(h.it.price, h.run, COST, WORTH), 0),
      set = hand.map((h) => h.it),
      opt = { rest: D.rest, cost: COST, worth: WORTH },
      same = season(set, RULES.same, opt).profit,
      best = season(set, { perfect: true }, opt).profit,
      wait = season(set, RULES.wait, opt).profit;
    $("result").innerHTML = `<div class="till"><div>You made<b>${cash(mine)}</b></div><div>Copying last year<b>${cash(same)}</b></div><div>Ordering half, then looking<b>${cash(wait)}</b></div><p>${mine > Math.max(same, wait) ? "You beat both rules." : mine > same ? "You beat copying last year, but not the wait-and-see rule." : mine === same ? "That’s just what copying last year makes." : "Copying last year would have done better this time."} Knowing the future would have made ${cash(best)}. This assumes each item costs half its price and leftovers go for a quarter of it.</p></div>`;
  }
  draw();
};

/* ---------- last year against this year ---------- */
function slope() {
  const c = $("slope"),
    w = c.clientWidth,
    H = c.clientHeight,
    d = Math.min(2, devicePixelRatio || 1),
    small = w < 700;
  c.width = w * d;
  c.height = H * d;
  const g = c.getContext("2d");
  g.scale(d, d);
  const L = small ? 58 : 90,
    R = w - (small ? 128 : 330),
    lo = Math.log(40),
    hi = Math.log(20000),
    Y = (v) => H - 26 - ((Math.log(Math.max(40, v)) - lo) / (hi - lo)) * (H - 70);
  g.font = `700 ${small ? 14 : 18}px Text`;
  g.fillStyle = C.ink;
  g.textAlign = "left";
  g.fillText("Christmas 2010", 0, 18);
  g.textAlign = "right";
  g.fillText("Christmas 2011", R + 62, 18);
  g.font = `500 ${small ? 13 : 15}px Text`;
  for (const v of [100, 1000, 10000]) g.fillText(num(v), L - 14, Y(v) + 5);
  const top = D.items.slice(0, 20),
    line = (i, col, lw) => {
      g.strokeStyle = col;
      g.lineWidth = lw;
      g.beginPath();
      g.moveTo(L, Y(add(i.last)));
      g.lineTo(R, Y(add(i.now)));
      g.stroke();
    };
  D.items.slice(20).forEach((i) => line(i, "#eeb9c6", 1.5));
  top.forEach((i) => line(i, add(i.now) < add(i.last) ? C.berry : C.pine, 3));
  g.textAlign = "left";
  g.font = `650 ${small ? 11.5 : 15}px Text`;
  const used = [];
  for (const i of [...top].sort((a, b) => Math.abs(Math.log(add(b.now) / add(b.last))) - Math.abs(Math.log(add(a.now) / add(a.last))))) {
    const y = Y(add(i.now)) + 5;
    if (used.some((u) => Math.abs(u - y) < 19)) continue;
    used.push(y);
    g.fillStyle = add(i.now) < add(i.last) ? C.berry : C.pine;
    let t = nice(i.name);
    while (g.measureText(t).width > w - R - 10) t = t.slice(0, -2).trimEnd() + "…";
    g.fillText(t.replace(/……+/, "…"), R + 8, y);
  }
  const fell = top.filter((i) => add(i.now) < add(i.last)).length,
    half = D.items.filter((i) => add(i.now) <= add(i.last) / 2).length,
    twice = D.items.filter((i) => add(i.now) >= add(i.last) * 2).length;
  $("stars").textContent = `Of the 20 best sellers of 2010, ${fell} sold less in 2011. Across all ${D.items.length} items, ${half} fell by half or more and ${twice} at least doubled. The shop also brought in ${D.fresh[0]} new Christmas items that year, with no past sales to go on at all.`;
  c.setAttribute("aria-label", $("stars").textContent);
}

/* ---------- the rules ---------- */
function rules() {
  const wait = +$("wait").value,
    cost = $("cost").value / 100,
    worth = Math.min($("worth").value / 100, cost);
  $("wv").textContent = wait ? many(wait, "week") : "no time";
  $("cv").textContent = Math.round(cost * 100) + "%";
  $("lv").textContent = Math.round(worth * 100) + "%";
  const opt = { rest: D.rest, wait, cost, worth },
    best = season(D.items, { perfect: true }, opt).profit,
    all = Object.values(RULES).map((r) => [r, season(D.items, r, opt)]),
    top = Math.max(...all.map((a) => a[1].profit));
  $("rules").innerHTML =
    all
      .map(([r, t]) => {
        const s = Math.max(0, (100 * t.profit) / best);
        return `<div class="rule${t.profit === top ? " top" : ""}"><strong>${r.name}</strong><div><i style="width:${s}%"></i><span class="${s < 48 ? "out" : ""}"><b>${cash(t.profit)}</b><em style="font-style:normal">${Math.round((100 * t.missed) / t.wanted)}% missed, ${Math.round((100 * t.left) / t.bought)}% left over</em></span></div></div>`;
      })
      .join("") + `<p>The full bar is ${cash(best)}, what you’d make if you knew the future.</p>`;
}
for (const id of ["wait", "cost", "worth"]) $(id).oninput = rules;
$("count").textContent = D.items.length;
document.fonts.ready.then(() => Promise.all([document.fonts.load("700 16px Text"), document.fonts.load("600 40px Show")])).then(() => {
  deal();
  slope();
  rules();
});
let wide = innerWidth;
addEventListener("resize", () => {
  if (innerWidth === wide) return;
  wide = innerWidth;
  document.querySelectorAll(".tag canvas").forEach((c, k) => bars(c, hand[k]));
  slope();
  rules();
});
