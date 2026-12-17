"use strict";

const $ = (id) => document.getElementById(id);
const form = $("controls");
const runBtn = $("run");
const inr = new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR", minimumFractionDigits: 2 });
const fmtMoney = (paise) => inr.format(paise / 100);
const fmtInt = (n) => n.toLocaleString("en-IN");

const pct = (v) => `${Math.round(v * 100)}%`;
const outputs = {
  lost_response: pct,
  webhook_failure: pct,
  lost_ack: pct,
  outage_minutes: (v) => (Number(v) === 0 ? "none" : `${v} min`),
};

function syncOutputs() {
  for (const [id, fmt] of Object.entries(outputs)) {
    form.querySelector(`output[for="${id}"]`).textContent = fmt($(id).value);
  }
}

function readConfig() {
  const num = (id) => Number($(id).value);
  return {
    seed: Math.trunc(num("seed")) || 1,
    merchants: num("merchants"),
    operations: num("operations"),
    lost_response: num("lost_response"),
    webhook_failure: num("webhook_failure"),
    lost_ack: num("lost_ack"),
    outage_minutes: num("outage_minutes"),
    fee_bps: 200,
    max_client_retries: 5,
    timeline_entries: 120,
  };
}

function el(tag, attrs = {}, text) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
}

function render(rep) {
  const verdict = $("verdict");
  verdict.className = `verdict ${rep.passed ? "pass" : "fail"}`;
  verdict.replaceChildren(
    el("p", { class: "verdict-title" }, rep.passed ? "Every invariant held." : "An invariant failed."),
    el("p", { class: "verdict-sub" },
      `${fmtInt(rep.lost_responses)} lost responses, ${fmtInt(rep.webhooks.retries)} webhook retries, ` +
      `${fmtInt(rep.duplicates_ignored)} duplicate deliveries, over ${rep.sim_time} of simulated time.`),
  );

  $("checks").replaceChildren(...rep.checks.map((c) => {
    const li = el("li", { class: c.ok ? "ok" : "bad" });
    li.append(el("span", { class: "mark", "aria-hidden": "true" }, c.ok ? "✓" : "✕"),
      el("span", { class: "name" }, c.name), el("span", { class: "detail" }, c.detail));
    return li;
  }));

  const statuses = rep.statuses || {};
  const stats = [
    ["Requests sent", fmtInt(rep.requests), `${fmtInt(rep.operations)} operations`],
    ["Answered from idempotency store", fmtInt(rep.replays), "retries that did not run twice"],
    ["Captured", fmtMoney(rep.volume), `${fmtInt(statuses.captured || 0)} fully captured`],
    ["Refunded", fmtMoney(rep.refunds), `${fmtInt((statuses.refunded || 0) + (statuses.partially_refunded || 0))} payments`],
    ["Webhook attempts", fmtInt(rep.webhooks.attempts), `${fmtInt(rep.webhooks.total)} events`],
    ["Dead-lettered", fmtInt(rep.webhooks.dead_letter), "gave up after 15 tries"],
  ];
  $("stats").replaceChildren(...stats.map(([k, v, sub]) => {
    const div = el("div");
    div.append(el("dt", {}, k), el("dd", {}, v), el("dd", { class: "sub" }, sub));
    return div;
  }));

  const tbody = $("ledger").querySelector("tbody");
  let sum = 0;
  tbody.replaceChildren(...rep.balances.map((b) => {
    sum += b.amount;
    const tr = el("tr");
    tr.append(el("th", { scope: "row" }, b.account),
      el("td", {}, b.amount > 0 ? fmtMoney(b.amount) : ""),
      el("td", {}, b.amount < 0 ? fmtMoney(-b.amount) : ""));
    return tr;
  }));
  $("ledger-sum").textContent = sum === 0 ? "₹0.00 · balanced" : fmtMoney(sum);

  $("log").replaceChildren(...rep.timeline.map((line) => {
    const cls = /lost|gave up|rejected/.test(line) ? "warn" : /idempotency/.test(line) ? "good" : "";
    return el("li", cls ? { class: cls } : {}, line);
  }));
}

function run(event) {
  if (event) event.preventDefault();
  if (typeof window.paylaneRun !== "function") return;
  runBtn.disabled = true;
  runBtn.textContent = "Running…";
  // Let the button repaint before the synchronous WebAssembly call.
  requestAnimationFrame(() => setTimeout(() => {
    try {
      const rep = JSON.parse(window.paylaneRun(JSON.stringify(readConfig())));
      if (rep.error) throw new Error(rep.error);
      render(rep);
    } catch (err) {
      $("verdict").className = "verdict fail";
      $("verdict").replaceChildren(el("p", { class: "verdict-title" }, "The simulation could not run."),
        el("p", { class: "verdict-sub" }, String(err.message || err)));
    } finally {
      runBtn.disabled = false;
      runBtn.textContent = "Run simulation";
    }
  }, 0));
}

form.addEventListener("input", syncOutputs);
form.addEventListener("submit", run);
$("shuffle").addEventListener("click", () => {
  $("seed").value = Math.floor(Math.random() * 1_000_000);
  run();
});
syncOutputs();

window.addEventListener("paylane-ready", () => {
  runBtn.disabled = false;
  runBtn.textContent = "Run simulation";
  run();
});

(async () => {
  try {
    const go = new Go();
    const result = await WebAssembly.instantiateStreaming(fetch("paylane.wasm"), go.importObject);
    go.run(result.instance);
  } catch (err) {
    runBtn.textContent = "Engine failed to load";
    $("verdict").className = "verdict fail";
    $("verdict").replaceChildren(el("p", { class: "verdict-title" }, "The engine could not load."),
      el("p", { class: "verdict-sub" }, "This browser may not support WebAssembly."));
  }
})();
