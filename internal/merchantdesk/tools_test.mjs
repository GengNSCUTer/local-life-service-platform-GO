import test from "node:test";
import assert from "node:assert/strict";
import "./tools.js";

const {estimate, csv} = globalThis.MerchantTools;
const sample = {priceCents: 1500, costCents: 901, feeBps: 300, fixedCents: 1109, targetBps: 1500};
const quote = overrides => estimate({...sample, ...overrides});

test("single voucher profit and recovery volume round conservatively", () => {
  assert.deepEqual(quote({}), {
    unitProfitCents: 554, breakEvenPriceCents: 929, breakEvenUnits: 3, targetPriceCents: 1099,
  });
  assert.equal(quote({priceCents: 1}).breakEvenUnits, null);
  assert.equal(quote({priceCents: 1, fixedCents: 0}).breakEvenUnits, 0);
  assert.equal(quote({costCents: 1, feeBps: 1, targetBps: 500}).targetPriceCents, 3);
  assert.equal(quote({feeBps: 10000}).breakEvenPriceCents, null);
  assert.equal(quote({feeBps: 10000, costCents: 0, targetBps: 0}).targetPriceCents, 1);
  assert.equal(quote({feeBps: 300, costCents: 0, targetBps: 9700}).targetPriceCents, 100);
  assert.equal(quote({feeBps: 301, costCents: 0, targetBps: 9700}).targetPriceCents, null);
  assert.equal(quote({feeBps: 300, targetBps: 9700}).targetPriceCents, null);
  assert.equal(quote({feeBps: 0, targetBps: 0}).targetPriceCents, sample.costCents);
});

test("recommended prices are the first to achieve the requested margin after the rounded fee", () => {
  for (const costCents of [0, 1, 9, 999]) {
    for (const feeBps of [0, 1, 111, 5000, 9999, 10000]) {
      for (const targetBps of [0, 1, 333, 5000, 9999, 10000]) {
        const options = {costCents, feeBps, targetBps};
        const {targetPriceCents, breakEvenPriceCents} = quote(options);
        for (const [price, rate] of [[targetPriceCents, targetBps], [breakEvenPriceCents, 0]]) {
          const d = 10000 - feeBps - rate;
          if (d < 0 || (d === 0 && costCents > 0)) {
            assert.equal(price, null);
            continue;
          }
          const floor = costCents === 0 ? 1 : Math.ceil(costCents * 10000 / d);
          assert.ok(price >= floor && price < floor + 10000);
          const reaches = p => (p - Math.ceil(p * feeBps / 10000) - costCents) * 10000 >= p * rate;
          assert.ok(reaches(price));
          for (let p = floor; p < price; p++) assert.ok(!reaches(p));
        }
      }
    }
  }
});

test("reject ambiguous input or unsafe output", () => {
  for (const n of [null, "1", 1.5, -1, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => quote({costCents: n}));
  }
  for (const input of [{priceCents: 0}, {feeBps: 10001}, {targetBps: 10001}, {costCents: Number.MAX_SAFE_INTEGER}]) {
    assert.throws(() => quote(input));
  }
  const n = Number.MAX_SAFE_INTEGER;
  assert.equal(quote({priceCents: n, feeBps: 1, costCents: 0}).unitProfitCents,
    Number(BigInt(n) * 9999n / 10000n));
});

const headers = "date,net_cents,refunds,net_redemptions,claimed_users,paid_users,redeemed_users,pay_bps,redeem_bps";
function history() {
  return Array.from({length: 8}, (_, i) => ({
    date: new Date(Date.UTC(2024, 1, 26 + i)).toISOString().slice(0, 10), fallback: "",
    facts: headers.split(",").slice(1).map((key, j) => ({
      key, label: "=untrusted", value: [-500, 1, -2, 12, 8, 2, 6666, 1666][j],
    })).reverse(),
  }));
}

test("export leap day in fixed order, omit blocked days and ignore labels", () => {
  const days = history();
  days[0] = {date: days[0].date, fallback: "unsealed", facts: []};
  const lines = csv(days).trimEnd().split("\r\n");
  assert.equal(lines.length, 8);
  assert.equal(lines[0], headers);
  assert.equal(lines[3], "2024-02-29,-500,1,-2,12,8,2,6666,1666");
});

test("refuse malformed rows, unsafe values, incorrect rates or empty export", () => {
  for (const edit of [
    d => d.pop(), d => d.reverse(), d => d[0].date = "2024-02-31",
    d => d[0].date = "=cmd", d => d[0].facts[0].value++,
    d => d[0].facts[7].value = 2**53, d => d[0].facts[7].value = "=cmd",
    d => d[0].facts[0].key = "refunds", d => d[0].fallback = "missing",
    d => d.forEach(v => { v.fallback = "unsealed"; v.facts = []; }),
  ]) {
    const d = history();
    edit(d);
    assert.throws(() => csv(d));
  }
});
