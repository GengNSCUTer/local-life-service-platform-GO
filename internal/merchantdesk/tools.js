// Port of calculate_break_even and calculate_pricing_suggestions from Nexscope:
// https://github.com/nexscope-ai/eCommerce-Skills/blob/dac94bc9f9d79def23a306738f3762d1ff834fe3/profit-margin-calculator/profit-margin-calculator-shopify/scripts/calculator.py
// Copyright (c) 2026 Nexscope AI. MIT, see licences/nexscope.txt.
// Adapted to one voucher, integer cents and basis points, explicit rates,
// conservative rounding and null when fixed costs cannot be recovered.
(() => {
  "use strict";
  const scale = 10000n;

  function safe(value) {
    const n = Number(value);
    if (!Number.isSafeInteger(n)) throw new RangeError("计算结果超出安全整数范围");
    return n;
  }

  function ceilRatio(n, d) {
    return d > 0n ? safe((n + d - 1n) / d) : null;
  }

  // The upstream continuous formula is only a lower bound once each fee
  // is rounded up. Check each cent until the first attainable price. A
  // multiple of 10000 always has an exact fee, so at most 10000 checks.
  function minimumPrice(cost, retained, target) {
    const margin = retained - target;
    if (margin < 0n || (margin === 0n && cost > 0n)) return null;
    let price = cost === 0n ? 1n : (cost * scale + margin - 1n) / margin;
    while ((price * retained / scale - cost) * scale < target * price) price++;
    return safe(price);
  }

  function estimate({priceCents, costCents, feeBps, fixedCents, targetBps}) {
    const inputs = [priceCents, costCents, feeBps, fixedCents, targetBps];
    if (!inputs.every(n => Number.isSafeInteger(n) && n >= 0) ||
        priceCents === 0 || feeBps > 10000 || targetBps > 10000) {
      throw new RangeError("请填写非负整数，售价须为正，费率和目标利润率不可超过百分之百");
    }
    const [price, cost, fee, fixed, target] = inputs.map(BigInt);
    const retained = scale - fee;
    const profit = price * retained / scale - cost;
    return {
      unitProfitCents: safe(profit),
      breakEvenPriceCents: minimumPrice(cost, retained, 0n),
      breakEvenUnits: fixed === 0n ? 0 : ceilRatio(fixed, profit),
      targetPriceCents: minimumPrice(cost, retained, target),
    };
  }

  const columns = ["net_cents", "refunds", "net_redemptions", "claimed_users",
                   "paid_users", "redeemed_users", "pay_bps", "redeem_bps"];

  function csv(days) {
    if (!Array.isArray(days) || days.length !== 8) throw new Error("需要连续八天的记录");
    const rows = [["date", ...columns].join(",")];
    let previous;
    for (const {date, fallback, facts} of days) {
      if (typeof date !== "string" || !/^[1-9]\d{3}-\d{2}-\d{2}$/.test(date)) {
        throw new Error("日期格式无效");
      }
      const stamp = Date.parse(date);
      if (!Number.isFinite(stamp) || new Date(stamp).toISOString().slice(0, 10) !== date ||
          (previous !== undefined && stamp - previous !== 86400000)) {
        throw new Error("日期无效或不连续");
      }
      previous = stamp;
      if (typeof fallback !== "string" || !Array.isArray(facts)) throw new Error("记录结构无效");
      if (fallback) {
        if (facts.length) throw new Error("异常日期不应携带指标");
        continue;
      }
      const values = new Map(facts.map(f => [f.key, f.value]));
      if (facts.length !== columns.length || !columns.every(key => Number.isSafeInteger(values.get(key)))) {
        throw new Error("指标缺失、重复或超出安全整数范围");
      }
      const row = columns.map(key => values.get(key));
      const [, refunds, , claimed, paid, redeemed, payBps, redeemBps] = row;
      const rate = users => BigInt(users) * scale / BigInt(claimed);
      if (refunds < 0 || claimed < 10 || paid > claimed || redeemed > paid || redeemed < 0 ||
          rate(paid) !== BigInt(payBps) || rate(redeemed) !== BigInt(redeemBps)) {
        throw new Error("同批人数、比例或退款笔数无效");
      }
      rows.push([date, ...row].join(","));
    }
    if (rows.length === 1) throw new Error("没有可导出的合格日期");
    return rows.join("\r\n") + "\r\n";
  }

  globalThis.MerchantTools = Object.freeze({estimate, csv});
})();
