// zerosum console: a thin client over the public HTTP API, nothing privileged.
// Every request it makes is shown in the Wire panel, so the page doubles as API documentation.

const STORE = "zerosum.console.v1";
const CURRENCY = "USD";
const MAX_WIRE = 150;

const money = new Intl.NumberFormat("en-US", { style: "currency", currency: CURRENCY });
const plain = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const fmt = (minor) => money.format(minor / 100);
const tail = (id) => (id ? `…${String(id).slice(-6)}` : "");
const newKey = () => crypto.randomUUID();
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;

const state = {
  key: null,
  prefix: null,
  roles: {}, // name -> account id, for the seeded accounts
  holds: [], // hold ids, newest first
  accounts: [],
  byId: new Map(),
  holdData: new Map(),
  selected: null,
  entriesCursor: null,
  seenEntries: new Set(),
  lastTransfer: null, // { body, key } of the last fresh transfer
  webhook: null, // { endpointId, secret, sinkToken, url } of the test endpoint
};

// ---------------------------------------------------------------------------------- DOM
function h(tag, props, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props ?? {})) {
    if (v == null || v === false) continue;
    if (k === "class") el.className = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const kid of kids.flat(Infinity)) {
    if (kid == null || kid === false) continue;
    el.append(kid instanceof Node ? kid : String(kid));
  }
  return el;
}

const SVG = "http://www.w3.org/2000/svg";
function svg(tag, attrs, ...kids) {
  const el = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs ?? {})) if (v != null) el.setAttribute(k, v);
  for (const kid of kids.flat()) if (kid != null) el.append(kid);
  return el;
}

function toast(message, kind = "ok") {
  const el = h("div", { class: `toast ${kind}` }, message);
  $("#toasts").append(el);
  setTimeout(() => {
    el.classList.add("leaving");
    setTimeout(() => el.remove(), 300);
  }, 3800);
}

function animateNumber(el, from, to, format, ms = 650) {
  if (reduceMotion || from === to) {
    el.textContent = format(to);
    return;
  }
  const start = performance.now();
  const step = (now) => {
    const t = Math.min(1, (now - start) / ms);
    const eased = 1 - Math.pow(1 - t, 3);
    el.textContent = format(Math.round(from + (to - from) * eased));
    if (t < 1) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

function parseMoney(value) {
  const cleaned = String(value).replace(/[$,\s]/g, "");
  if (!/^\d+(\.\d{1,2})?$/.test(cleaned)) return null;
  const minor = Math.round(parseFloat(cleaned) * 100);
  return minor > 0 ? minor : null;
}

// --------------------------------------------------------------------------- persistence
function save() {
  const { key, prefix, roles, holds, webhook } = state;
  localStorage.setItem(STORE, JSON.stringify({ key, prefix, roles, webhook, holds: holds.slice(0, 30) }));
}

function load() {
  try {
    return JSON.parse(localStorage.getItem(STORE));
  } catch {
    return null;
  }
}

// ----------------------------------------------------------------------------- the wire
let wireSeq = 0;

async function api(method, path, { body, idem, auth = true } = {}) {
  const headers = {};
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (auth && state.key) headers["Authorization"] = `Bearer ${state.key}`;
  if (idem) headers["Idempotency-Key"] = idem;

  const entry = { id: ++wireSeq, method, path, headers, body, status: null, ms: null };
  const el = wireAdd(entry);
  const started = performance.now();
  let res;
  let data = null;
  try {
    res = await fetch(path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = text;
    }
  } catch (err) {
    entry.status = 0;
    entry.ms = performance.now() - started;
    entry.response = { title: "Network error", detail: String(err) };
    wireUpdate(el, entry);
    return { ok: false, status: 0, data: entry.response, replayed: false, ms: entry.ms };
  }
  entry.status = res.status;
  entry.ms = performance.now() - started;
  entry.replayed = res.headers.get("Idempotent-Replayed") === "true";
  entry.resHeaders = {};
  for (const name of ["content-type", "idempotent-replayed", "retry-after", "location"]) {
    const v = res.headers.get(name);
    if (v) entry.resHeaders[name] = v;
  }
  entry.response = data;
  wireUpdate(el, entry);

  if (res.status === 401 && auth && state.key) {
    sandboxGone();
  }
  return { ok: res.ok, status: res.status, data, replayed: entry.replayed, ms: entry.ms, headers: res.headers };
}

function wireAdd(entry) {
  const list = $("#wire");
  const el = h("li", { class: "wire-item" + (entry.method === "GET" ? " is-read" : "") });
  if ($("#show-reads").checked) el.classList.add("show");
  list.prepend(el);
  while (list.children.length > MAX_WIRE) list.lastElementChild.remove();
  wireUpdate(el, entry);
  return el;
}

function wireUpdate(el, entry) {
  const open = el.querySelector(".wire-body") && !el.querySelector(".wire-body").hidden;
  const statusClass = entry.status === null ? "s-pending" : `s-${String(entry.status)[0]}`;
  const head = h(
    "button",
    { class: "wire-head", type: "button", "aria-expanded": String(!!open) },
    h("span", { class: `m m-${entry.method}` }, entry.method),
    h("span", { class: "p", title: entry.path }, entry.path),
    h("span", { class: `s ${statusClass}` }, entry.status === null ? "···" : entry.status || "ERR"),
    h("span", { class: "ms" }, entry.ms == null ? "" : `${entry.ms.toFixed(0)} ms`),
  );
  const tags = h("div", { class: "wire-tags" });
  if (entry.headers["Idempotency-Key"]) {
    tags.append(h("span", { class: "wtag wtag-key" }, `key ${entry.headers["Idempotency-Key"].slice(0, 8)}`));
  }
  if (entry.replayed) tags.append(h("span", { class: "wtag wtag-replay" }, "↺ replayed"));
  if (entry.response && typeof entry.response === "object" && entry.response.code && entry.status >= 400) {
    tags.append(h("span", { class: "wtag wtag-code" }, entry.response.code));
  }
  if (entry.response?.posted !== undefined && entry.path === "/demo/race") {
    tags.append(h("span", { class: "wtag" }, `${entry.response.posted}/${entry.response.attempts} posted`));
  }

  const body = h("div", { class: "wire-body", hidden: !open });
  const shownHeaders = Object.entries(entry.headers).map(([k, v]) =>
    h("div", {}, h("b", {}, k), ": ", k === "Authorization" ? `Bearer ${state.prefix ?? "zs_"}…` : v),
  );
  body.append(
    h("div", { class: "wire-section" }, h("h4", {}, "Request"), h("div", { class: "headers" }, shownHeaders), entry.body !== undefined ? jsonView(entry.body) : null),
  );
  if (entry.status !== null) {
    const resHeaders = Object.entries(entry.resHeaders ?? {}).map(([k, v]) => h("div", {}, h("b", {}, k), ": ", v));
    body.append(
      h("div", { class: "wire-section" }, h("h4", {}, `Response · ${entry.status}`), h("div", { class: "headers" }, resHeaders), entry.response != null ? jsonView(entry.response) : null),
    );
  }
  body.append(
    h("div", { class: "wire-actions" }, h("button", { class: "chip-btn", type: "button", onclick: () => copy(curlFor(entry), "curl command copied") }, "copy as curl")),
  );
  head.addEventListener("click", () => {
    body.hidden = !body.hidden;
    head.setAttribute("aria-expanded", String(!body.hidden));
  });
  el.replaceChildren(head, tags, body);
  if (entry.replayed) {
    el.classList.add("flash-replay");
    setTimeout(() => el.classList.remove("flash-replay"), 2500);
  }
}

function jsonView(value) {
  const pre = h("pre", { class: "json" });
  const walk = (v, indent) => {
    const pad = "  ".repeat(indent);
    if (Array.isArray(v)) {
      if (!v.length) return pre.append("[]");
      pre.append("[\n");
      v.forEach((item, i) => {
        pre.append(pad + "  ");
        walk(item, indent + 1);
        pre.append(i < v.length - 1 ? ",\n" : "\n");
      });
      pre.append(pad + "]");
    } else if (v && typeof v === "object") {
      const keys = Object.keys(v);
      if (!keys.length) return pre.append("{}");
      pre.append("{\n");
      keys.forEach((k, i) => {
        pre.append(pad + "  ", h("span", { class: "j-key" }, JSON.stringify(k)), ": ");
        walk(v[k], indent + 1);
        pre.append(i < keys.length - 1 ? ",\n" : "\n");
      });
      pre.append(pad + "}");
    } else if (typeof v === "string") {
      pre.append(h("span", { class: "j-str" }, JSON.stringify(v)));
    } else if (typeof v === "number") {
      pre.append(h("span", { class: "j-num" }, String(v)));
    } else {
      pre.append(h("span", { class: "j-lit" }, String(v)));
    }
  };
  walk(value, 0);
  return pre;
}

function curlFor(entry) {
  const quote = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const parts = [`curl -X ${entry.method} ${quote(location.origin + entry.path)}`];
  for (const [k, v] of Object.entries(entry.headers)) parts.push(`-H ${quote(`${k}: ${v}`)}`);
  if (entry.body !== undefined) parts.push(`-d ${quote(JSON.stringify(entry.body))}`);
  return parts.join(" \\\n  ");
}

async function copy(text, message) {
  try {
    await navigator.clipboard.writeText(text);
    toast(message);
  } catch {
    toast("Couldn't access the clipboard", "warn");
  }
}

// ------------------------------------------------------------------------- accounts
const cards = new Map(); // account id -> { el, balance }

async function refreshAccounts() {
  const all = [];
  let cursor = null;
  do {
    const r = await api("GET", `/accounts?limit=200${cursor ? `&cursor=${cursor}` : ""}`);
    if (!r.ok) return false;
    all.push(...r.data.data);
    cursor = r.data.next_cursor;
  } while (cursor && all.length < 1000);
  state.accounts = all;
  state.byId = new Map(all.map((a) => [a.id, a]));
  renderAccounts();
  renderInvariant();
  fillSelects();
  return true;
}

function heldOut(a) {
  return a.normal_balance === "credit" ? a.debits_pending : a.credits_pending;
}
function incoming(a) {
  return a.normal_balance === "credit" ? a.credits_pending : a.debits_pending;
}

function renderAccounts() {
  const list = $("#account-list");
  for (const [id, card] of cards) {
    if (!state.byId.has(id)) {
      card.el.remove();
      cards.delete(id);
    }
  }
  const max = Math.max(1, ...state.accounts.map((a) => Math.max(0, a.balance)));
  for (const a of state.accounts) {
    let card = cards.get(a.id);
    if (!card) {
      card = { el: buildCard(a), balance: a.balance };
      cards.set(a.id, card);
    }
    list.append(card.el); // keeps API order; moves existing nodes rather than rebuilding
    updateCard(card, a, max);
  }
}

function buildCard(a) {
  const tags = h(
    "span",
    { class: "acct-tags" },
    h("span", { class: `tag ${a.normal_balance === "debit" ? "tag-dr" : "tag-cr"}`, title: `${a.normal_balance}-normal` }, a.normal_balance === "debit" ? "DR" : "CR"),
    a.allow_overdraft ? h("span", { class: "tag tag-od", title: "overdraft allowed" }, "OD") : null,
  );
  const el = h(
    "button",
    { class: "acct", type: "button", "data-normal": a.normal_balance, "aria-pressed": "false", onclick: () => selectAccount(a.id) },
    h("div", { class: "acct-top" }, h("span", { class: "acct-name" }, a.name), tags),
    h("div", { class: "acct-balance num" }, fmt(a.balance)),
    h("div", { class: "bar" }, h("div", { class: "bar-fill", style: "width:0%" }, h("span", { class: "bar-held", style: "width:0%" }))),
    h("div", { class: "acct-meta" }, h("span", { class: "avail" }), h("span", { class: "held" })),
  );
  return el;
}

function updateCard(card, a, max) {
  const { el } = card;
  const balanceEl = $(".acct-balance", el);
  if (card.balance !== a.balance) {
    const dir = a.balance > card.balance ? "up" : "down";
    el.classList.remove("up", "down", "flash");
    void el.offsetWidth; // restart the animation
    el.classList.add(dir, "flash");
    setTimeout(() => el.classList.remove("up", "down", "flash"), 1400);
    animateNumber(balanceEl, card.balance, a.balance, fmt);
    card.balance = a.balance;
  }
  const held = heldOut(a);
  const width = (Math.max(0, a.balance) / max) * 100;
  const heldPct = a.balance > 0 ? (Math.min(held, a.balance) / a.balance) * 100 : 0;
  $(".bar-fill", el).style.width = `${width}%`;
  $(".bar-held", el).style.width = `${heldPct}%`;
  const avail = $(".avail", el);
  avail.replaceChildren("available ", h("b", { class: "num" }, fmt(a.available)));
  const heldEl = $(".held", el);
  const parts = [];
  if (held) parts.push("held ", h("b", { class: "num" }, fmt(held)));
  if (incoming(a)) parts.push(held ? " · " : "", "incoming ", h("b", { class: "num" }, fmt(incoming(a))));
  heldEl.replaceChildren(...parts);
  el.setAttribute("aria-pressed", String(state.selected === a.id));
  el.setAttribute("aria-label", `${a.name}: balance ${fmt(a.balance)}, available ${fmt(a.available)}`);
}

let invPrev = { debits: 0, credits: 0 };
function renderInvariant() {
  const sum = (field) => state.accounts.reduce((n, a) => n + a[field], 0);
  const debits = sum("debits_posted");
  const credits = sum("credits_posted");
  animateNumber($("#inv-debits"), invPrev.debits, debits, fmt);
  animateNumber($("#inv-credits"), invPrev.credits, credits, fmt);
  invPrev = { debits, credits };
  const diff = debits - credits;
  $("#inv-diff").textContent = plain.format(diff / 100);
  $("#inv-zero").classList.toggle("broken", diff !== 0);
  $("#inv-pending").textContent = fmt(sum("debits_pending"));
  const open = state.holds.filter((id) => state.holdData.get(id)?.status === "pending").length;
  $("#inv-holds").textContent = open;
  $("#inv-count").textContent = state.accounts.length;
}

function fillSelects() {
  for (const select of $$("select[data-accounts]")) {
    const current = select.value;
    select.replaceChildren(
      ...state.accounts.map((a) => h("option", { value: a.id }, `${a.name} · ${fmt(a.available)}`)),
    );
    if (current && state.byId.has(current)) select.value = current;
  }
}

function setSelect(form, name, id) {
  if (id && state.byId.has(id)) form.elements[name].value = id;
}

async function selectAccount(id) {
  state.selected = id;
  for (const [cid, card] of cards) card.el.setAttribute("aria-pressed", String(cid === id));
  await loadEntries(true);
}

// -------------------------------------------------------------------------- entries
async function loadEntries(reset) {
  const id = state.selected;
  const account = state.byId.get(id);
  if (!account) return;
  $("#ledger-account").textContent = `· ${account.name}`;
  if (reset) state.entriesCursor = null;
  const cursor = reset ? "" : `&cursor=${state.entriesCursor}`;
  const r = await api("GET", `/accounts/${id}/entries?limit=25${cursor}`);
  if (!r.ok || state.selected !== id) return;
  const rows = r.data.data.map((e) => entryRow(e, account));
  if (reset) $("#entries").replaceChildren(...rows);
  else $("#entries").append(...rows);
  for (const e of r.data.data) state.seenEntries.add(e.id);
  state.entriesCursor = r.data.next_cursor;
  $("#entries-more").hidden = !state.entriesCursor;
}

const timeFmt = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });

function entryRow(e, account) {
  const increases = e.direction === account.normal_balance;
  const fresh = state.seenEntries.size > 0 && !state.seenEntries.has(e.id);
  return h(
    "li",
    { class: `entry${fresh ? " fresh" : ""}` },
    h("span", { class: "e-time" }, timeFmt.format(new Date(e.created_at))),
    h("span", { class: "e-desc", title: e.description ?? "" }, e.description ?? "(no description)", h("small", {}, `txn ${tail(e.transaction_id)}`)),
    h("span", { class: `tag ${e.direction === "debit" ? "tag-dr" : "tag-cr"}` }, e.direction === "debit" ? "DR" : "CR"),
    h("span", { class: `e-amt num ${increases ? "plus" : "minus"}` }, `${increases ? "+" : "−"}${fmt(e.amount)}`),
    h("button", { class: "mini", type: "button", title: "Post the mirror-image transaction", onclick: () => reverse(e.transaction_id) }, "reverse"),
  );
}

async function reverse(transactionId) {
  const r = await api("POST", `/transactions/${transactionId}/reversal`, { body: {}, idem: newKey() });
  if (r.ok) toast(`Reversed ${tail(transactionId)}: a mirror-image transaction was posted`);
  else toast(`${r.data?.title ?? "Failed"}: ${r.data?.detail ?? ""}`, "err");
  await afterWrite();
}

async function afterWrite() {
  await refreshAccounts();
  if (state.selected) await loadEntries(true);
}

// ------------------------------------------------------------------------ results
function showResult(target, r, okText) {
  const box = typeof target === "string" ? $(target) : target;
  let cls, icon, title, detail, meta;
  if (r.ok && r.replayed) {
    cls = "replay";
    icon = "↺";
    title = "Replayed: no money moved";
    detail = `Same Idempotency-Key, same request, so the ledger returned the original result (${tail(r.data.id)}) with Idempotent-Replayed: true.`;
  } else if (r.ok) {
    cls = "ok";
    icon = "✓";
    title = okText(r.data);
  } else {
    cls = "err";
    icon = "✕";
    title = [r.data?.title ?? `HTTP ${r.status}`, r.data?.code ? h("span", { class: "code-chip" }, r.data.code) : null];
    detail = r.data?.detail;
    if (r.data?.errors?.length) detail = r.data.errors.map((e) => `${e.loc?.slice(1).join(".")}: ${e.msg}`).join("; ");
  }
  meta = `${r.status || "network"} · ${r.ms?.toFixed(0)} ms`;
  box.className = `result ${cls}`;
  box.replaceChildren(
    h("span", { class: "r-icon" }, icon),
    h("div", {}, h("div", { class: "r-title" }, title), detail ? h("div", { class: "r-detail" }, detail) : null, h("div", { class: "r-meta" }, meta)),
  );
}

// ----------------------------------------------------------------------- transfers
function readTransfer(form) {
  const amount = parseMoney(form.elements.amount.value);
  if (!amount) {
    toast("Enter an amount like 25 or 25.50", "warn");
    return null;
  }
  const body = {
    debit_account_id: form.elements.debit.value,
    credit_account_id: form.elements.credit.value,
    amount,
    currency: CURRENCY,
  };
  const description = form.elements.description.value.trim();
  if (description) body.description = description;
  return body;
}

async function submitTransfer(ev) {
  ev.preventDefault();
  const form = ev.currentTarget;
  const body = readTransfer(form);
  if (!body) return;
  const key = form.elements.key.value.trim() || newKey();
  const button = $("button[type=submit]", form);
  button.disabled = true;
  const r = await api("POST", "/transfers", { body, idem: key });
  button.disabled = false;
  showResult("#transfer-result", r, (t) => `Posted ${fmt(body.amount)} · txn ${tail(t.id)}`);
  state.lastTransfer = { body, key };
  $("#idem-last-key").textContent = key.slice(0, 18) + (key.length > 18 ? "…" : "");
  $("#idem-panel").hidden = false;
  $("#idem-result").replaceChildren();
  $("#idem-result").className = "result";
  form.elements.key.value = newKey(); // next send is a new request
  await afterWrite();
}

async function retryTransfer(tweak) {
  const last = state.lastTransfer;
  if (!last) return;
  const body = tweak ? { ...last.body, amount: last.body.amount + 100 } : last.body;
  const r = await api("POST", "/transfers", { body, idem: last.key });
  showResult("#idem-result", r, (t) => `Posted · txn ${tail(t.id)}`);
  if (!r.ok && r.data?.code === "idempotency_key_reused") {
    $("#idem-result .r-detail").textContent =
      "The key was already used for a different request (the amount changed), so the ledger refuses rather than guess which one you meant.";
  }
  await afterWrite();
}

// --------------------------------------------------------------------------- holds
async function submitHold(ev) {
  ev.preventDefault();
  const form = ev.currentTarget;
  const amount = parseMoney(form.elements.amount.value);
  if (!amount) return toast("Enter an amount like 40 or 40.00", "warn");
  const body = {
    debit_account_id: form.elements.debit.value,
    credit_account_id: form.elements.credit.value,
    amount,
    currency: CURRENCY,
    expires_in_seconds: Number(form.elements.expires.value),
  };
  const description = form.elements.description.value.trim();
  if (description) body.description = description;
  const r = await api("POST", "/holds", { body, idem: newKey() });
  showResult("#hold-result", r, (hold) => `Held ${fmt(hold.amount)}. Available drops now; nothing is posted until capture.`);
  if (r.ok) trackHold(r.data);
  await refreshAccounts();
}

function trackHold(hold) {
  state.holdData.set(hold.id, hold);
  if (!state.holds.includes(hold.id)) state.holds.unshift(hold.id);
  save();
  renderHolds();
}

async function captureHold(id, input) {
  const hold = state.holdData.get(id);
  const amount = parseMoney(input.value);
  if (!amount) return toast("Enter an amount to capture", "warn");
  const body = amount === hold.amount ? {} : { amount };
  const r = await api("POST", `/holds/${id}/post`, { body, idem: newKey() });
  showResult("#hold-result", r, (h2) =>
    h2.posted_amount < h2.amount
      ? `Captured ${fmt(h2.posted_amount)} of ${fmt(h2.amount)}; the other ${fmt(h2.amount - h2.posted_amount)} was released`
      : `Captured ${fmt(h2.posted_amount)} · txn ${tail(h2.posted_transaction_id)}`,
  );
  if (r.ok) trackHold(r.data);
  await afterWrite();
}

async function voidHold(id) {
  const r = await api("POST", `/holds/${id}/void`);
  showResult("#hold-result", r, (h2) => `Voided: ${fmt(h2.amount)} released back to available`);
  if (r.ok) trackHold(r.data);
  await afterWrite();
}

function renderHolds() {
  const name = (id) => state.byId.get(id)?.name ?? tail(id);
  const items = state.holds
    .map((id) => state.holdData.get(id))
    .filter(Boolean)
    .map((hold) => {
      const pending = hold.status === "pending";
      const created = Date.parse(hold.created_at);
      const expires = Date.parse(hold.expires_at);
      let note = null;
      if (hold.status === "posted") {
        note = `captured ${fmt(hold.posted_amount)}${hold.posted_amount < hold.amount ? ` · released ${fmt(hold.amount - hold.posted_amount)}` : ""} · txn ${tail(hold.posted_transaction_id)}`;
      } else if (hold.status === "expired") {
        note = "the expiry sweeper released it";
      } else if (hold.status === "voided") {
        note = "released by void";
      }
      const captureInput = h("input", { value: plain.format(hold.amount / 100).replace(/,/g, ""), inputmode: "decimal", "aria-label": "Amount to capture" });
      return h(
        "div",
        { class: `hold${pending ? "" : " resolved"}`, "data-hold": hold.id },
        h("span", { class: `status status-${hold.status}` }, hold.status),
        h("span", { class: "hold-route" }, h("b", { class: "hold-amt num" }, fmt(hold.amount)), "  ", h("b", {}, name(hold.debit_account_id)), " → ", h("b", {}, name(hold.credit_account_id)), hold.description ? ` · ${hold.description}` : ""),
        h("span", { class: "hold-timer", "data-created": created, "data-expires": expires }),
        pending ? h("div", { class: "hold-progress" }, h("span", { "data-created": created, "data-expires": expires })) : null,
        pending
          ? h(
              "div",
              { class: "hold-actions" },
              h("span", { class: "money-input" }, h("i", {}, "$"), captureInput),
              h("button", { class: "btn btn-primary btn-sm", type: "button", onclick: () => captureHold(hold.id, captureInput) }, "Capture"),
              h("button", { class: "btn btn-danger btn-sm", type: "button", onclick: () => voidHold(hold.id) }, "Void"),
            )
          : h("div", { class: "hold-note" }, note),
      );
    });
  $("#holds").replaceChildren(...items);
  tickHolds();
  renderInvariant();
}

function tickHolds() {
  const now = Date.now();
  for (const el of $$(".hold-timer")) {
    const hold = state.holdData.get(el.closest(".hold").dataset.hold);
    if (hold?.status !== "pending") {
      el.textContent = "";
      continue;
    }
    const left = Number(el.dataset.expires) - now;
    if (left <= 0) {
      el.textContent = "expiring…";
      continue;
    }
    const s = Math.ceil(left / 1000);
    el.textContent =
      s >= 86400 ? `${Math.floor(s / 86400)}d ${Math.floor((s % 86400) / 3600)}h` : s >= 3600 ? `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m` : `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
  }
  for (const bar of $$(".hold-progress span")) {
    const created = Number(bar.dataset.created);
    const expires = Number(bar.dataset.expires);
    bar.style.width = `${Math.max(0, Math.min(100, ((expires - now) / (expires - created)) * 100))}%`;
  }
}

async function pollHolds() {
  const pending = state.holds.filter((id) => state.holdData.get(id)?.status === "pending");
  let changed = false;
  for (const id of pending) {
    const r = await api("GET", `/holds/${id}`);
    if (!r.ok) continue;
    const before = state.holdData.get(id);
    if (before.status !== r.data.status) {
      changed = true;
      if (r.data.status === "expired") toast(`Hold of ${fmt(r.data.amount)} expired; the sweeper released it`, "warn");
    }
    state.holdData.set(id, r.data);
  }
  if (changed) {
    renderHolds();
    await afterWrite();
  }
}

async function loadHolds() {
  for (const id of state.holds) {
    const r = await api("GET", `/holds/${id}`);
    if (r.ok) state.holdData.set(id, r.data);
  }
  state.holds = state.holds.filter((id) => state.holdData.has(id));
  renderHolds();
}

// ---------------------------------------------------------------------------- race
async function runRace(ev) {
  ev.preventDefault();
  const form = ev.currentTarget;
  const start = parseMoney(form.elements.start.value);
  const each = parseMoney(form.elements.each.value);
  const attempts = Number(form.elements.attempts.value);
  if (!start || !each) return toast("Enter a starting balance and a withdrawal amount", "warn");

  const button = $("#race-btn");
  button.disabled = true;
  const status = $("#race-status");
  const say = (text) => status.replaceChildren(h("span", { class: "spinner" }), text);
  try {
    say("Setting up the race wallet…");
    if (!state.roles.race || !state.byId.has(state.roles.race)) {
      const r = await api("POST", "/accounts", { body: { name: "Race wallet", currency: CURRENCY, normal_balance: "credit" } });
      if (!r.ok) throw new Error(r.data?.detail ?? "could not create the race wallet");
      state.roles.race = r.data.id;
      save();
      await refreshAccounts();
    }
    const wallet = state.byId.get(state.roles.race);
    const gap = start - wallet.available;
    if (gap !== 0) {
      say(`${gap > 0 ? "Topping up" : "Trimming"} the race wallet to ${fmt(start)}…`);
      const body =
        gap > 0
          ? { debit_account_id: state.roles.cash, credit_account_id: wallet.id, amount: gap, currency: CURRENCY, description: "Race top-up" }
          : { debit_account_id: wallet.id, credit_account_id: state.roles.cash, amount: -gap, currency: CURRENCY, description: "Race reset" };
      const r = await api("POST", "/transfers", { body, idem: newKey() });
      if (!r.ok) throw new Error(r.data?.detail ?? "could not fund the race wallet");
    }
    say(`Firing ${attempts} withdrawals of ${fmt(each)} at once…`);
    const payee = state.roles.merchant && state.byId.has(state.roles.merchant) ? state.roles.merchant : state.roles.cash;
    const r = await api("POST", "/demo/race", {
      body: { debit_account_id: wallet.id, credit_account_id: payee, amount: each, attempts },
    });
    if (!r.ok) throw new Error(r.data?.detail ?? `race failed (HTTP ${r.status})`);
    status.replaceChildren();
    renderRace(r.data, { start, each, attempts });
    await afterWrite();
  } catch (err) {
    status.replaceChildren(h("span", { style: "color:var(--red)" }, `✕ ${err.message}`));
  } finally {
    button.disabled = false;
  }
}

function renderRace(result, { start, each, attempts }) {
  const expected = Math.min(attempts, Math.floor(start / each));
  const exact = result.posted === expected;
  const before = result.before[0];
  const after = result.after[0];
  const rejectedTotal = Object.values(result.rejected).reduce((a, b) => a + b, 0);
  const reasons = Object.entries(result.rejected).map(([code, n]) => `${n} ${code}`).join(", ") || "none";

  const verdict = h(
    "div",
    { class: `verdict${exact && result.audit.ok ? "" : " bad"}` },
    h("span", { class: "verdict-big" }, `${result.posted}/${result.attempts}`),
    h(
      "div",
      { class: "verdict-text" },
      exact
        ? [h("b", {}, `Exactly ${expected} withdrawals succeeded`), `, the most that ${fmt(start)} can cover at ${fmt(each)} each. The balance never went below zero.`]
        : [h("b", {}, `Expected ${expected}, got ${result.posted}.`), " Some attempts may have hit a timeout; see the rejection reasons."],
    ),
  );

  const stat = (label, value, sub, cls = "") =>
    h("div", { class: "stat" }, h("div", { class: "stat-label" }, label), h("div", { class: `stat-value ${cls}` }, value), sub ? h("div", { class: "stat-sub" }, sub) : null);

  const stats = h(
    "div",
    { class: "stats" },
    stat("Posted", String(result.posted), `expected ${expected}`, exact ? "good" : "bad"),
    stat("Rejected", String(rejectedTotal), reasons),
    stat("Balance", fmt(after.balance), `was ${fmt(before.balance)}`),
    stat("In flight", `${result.peak_in_flight}`, `peak, of ${result.concurrency} allowed at once`),
    stat("Wall time", `${result.elapsed_ms.toFixed(0)} ms`, `${result.attempts} transactions`),
    stat("Audit", result.audit.ok ? "✓ clean" : "✕ mismatch", "totals match entries", result.audit.ok ? "good" : "bad"),
  );

  const wrap = h("div", { class: "timeline-wrap" });
  const draw = () => wrap.replaceChildren(
    h(
      "div",
      { class: "timeline-head" },
      h("h3", {}, "Each bar is one database transaction"),
      h("div", { class: "legend" }, h("span", {}, h("i", { class: "l-posted" }), "posted"), h("span", {}, h("i", { class: "l-rejected" }), "rejected"), h("span", {}, h("i", { class: "l-wait" }), "waiting for a slot")),
    ),
    timeline(result),
    h(
      "div",
      { class: "timeline-foot" },
      h("span", {}, "rows sorted by start · slowed down to watch"),
      h("button", { class: "replay-btn", type: "button", onclick: draw }, "↻ replay"),
    ),
  );
  draw();

  const explain = h(
    "p",
    { class: "explain" },
    `The first ${result.peak_in_flight} attempts reached Postgres together. Each one's `,
    h("code", {}, "UPDATE accounts"),
    " queued on the same row lock. On getting it, the attempt re-read the latest committed balance, and the ",
    h("code", {}, "accounts_no_overdraft"),
    " check rejected any withdrawal that would take it below zero, rolling that transaction back. No locks are held in the app and nothing is checked in Python. A read-check-write version of this code let 25 of 50 through in the project's mutation tests.",
  );
  $("#race-result").replaceChildren(verdict, stats, wrap, explain);
}

function timeline(result) {
  const rows = [...result.results].sort((a, b) => a.started_ms - b.started_ms || a.attempt - b.attempt);
  const n = rows.length;
  const W = 720;
  const rowH = n > 60 ? 3 : n > 30 ? 5 : 8;
  const gap = n > 60 ? 1.5 : 2;
  const top = 6;
  const axis = 18;
  const H = top + n * (rowH + gap) + axis;
  const end = Math.max(result.elapsed_ms, 0.001);
  const x = (ms) => (ms / end) * W;
  const replayMs = 1800; // whole race replays over this long

  const grid = svg("g", { class: "grid" });
  for (const f of [0, 0.25, 0.5, 0.75, 1]) {
    const gx = Math.min(W - 0.5, Math.max(0.5, f * W));
    grid.append(svg("line", { x1: gx, x2: gx, y1: 0, y2: H - axis + 2 }));
    grid.append(svg("text", { x: gx, y: H - 4, "text-anchor": f === 0 ? "start" : f === 1 ? "end" : "middle" }, `${(f * end).toFixed(f * end < 10 ? 1 : 0)} ms`));
  }
  const bars = svg("g");
  rows.forEach((r, i) => {
    const y = top + i * (rowH + gap);
    if (r.started_ms > end * 0.01) {
      bars.append(svg("line", { class: "wait", x1: 0, x2: x(r.started_ms), y1: y + rowH / 2, y2: y + rowH / 2 }));
    }
    const delay = (r.started_ms / end) * replayMs;
    const dur = Math.max(80, ((r.finished_ms - r.started_ms) / end) * replayMs);
    const rect = svg(
      "rect",
      {
        class: `tl-bar bar-${r.outcome}`,
        x: x(r.started_ms),
        y,
        width: Math.max(2, x(r.finished_ms) - x(r.started_ms)),
        height: rowH,
        rx: Math.min(2, rowH / 2),
        style: `--delay:${delay.toFixed(0)}ms;--dur:${dur.toFixed(0)}ms`,
      },
      svg("title", {}, `attempt ${r.attempt + 1}: ${r.outcome}${r.code ? ` (${r.code})` : ""}, ${(r.finished_ms - r.started_ms).toFixed(1)} ms`),
    );
    bars.append(rect);
  });
  return svg(
    "svg",
    { class: "timeline", viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": `${result.posted} of ${result.attempts} attempts posted over ${result.elapsed_ms.toFixed(0)} milliseconds` },
    grid,
    bars,
  );
}

// ------------------------------------------------------------------------ webhooks
const encoder = new TextEncoder();
const verified = new Map(); // sink request id -> "ok" | "bad" | "na"

async function verifySignature(secret, header, body) {
  if (!crypto.subtle || !header) return "na";
  const fields = header.split(",").map((part) => part.split("="));
  const t = fields.find(([k]) => k === "t")?.[1];
  const candidates = fields.filter(([k]) => k === "v1").map(([, v]) => v);
  const key = await crypto.subtle.importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const mac = new Uint8Array(await crypto.subtle.sign("HMAC", key, encoder.encode(`${t}.${body}`)));
  const hex = [...mac].map((b) => b.toString(16).padStart(2, "0")).join("");
  const fresh = Math.abs(Date.now() / 1000 - Number(t)) < 300;
  return candidates.includes(hex) && fresh ? "ok" : "bad";
}

async function createTestEndpoint() {
  const button = $("#hooks-create");
  button.disabled = true;
  try {
    const sink = await api("POST", "/demo/sinks");
    if (!sink.ok) throw new Error(sink.data?.detail ?? "could not create a receiver");
    const endpoint = await api("POST", "/webhook-endpoints", {
      body: { url: sink.data.url, description: "Console test receiver" },
    });
    if (!endpoint.ok) throw new Error(endpoint.data?.detail ?? "could not subscribe");
    state.webhook = { endpointId: endpoint.data.id, secret: endpoint.data.secret, sinkToken: sink.data.token, url: sink.data.url };
    save();
    renderHooksSetup();
    toast("Subscribed. Every event from now on will be delivered here.");
    await pollHooks();
  } catch (err) {
    toast(err.message, "err");
  } finally {
    button.disabled = false;
  }
}

function renderHooksSetup() {
  const hook = state.webhook;
  $("#hooks-setup").hidden = !!hook;
  $("#hooks").hidden = !hook;
  if (!hook) return;
  $("#hooks-url").textContent = hook.url;
  $("#hooks-url").title = hook.url;
  $("#hooks-secret").textContent = `${hook.secret.slice(0, 12)}…`;
}

async function failNext() {
  const r = await api("POST", `/demo/sinks/${state.webhook.sinkToken}/fail`, { body: { count: 2 } });
  if (r.ok) {
    $("#hooks-fail-state").textContent = "The receiver will answer 500 to its next 2 requests. Now move some money.";
    toast("Next 2 deliveries will fail, then be retried", "warn");
  }
}

async function retryDelivery(id) {
  const r = await api("POST", `/webhook-deliveries/${id}/retry`);
  if (!r.ok) toast(`${r.data?.title ?? "Failed"}: ${r.data?.detail ?? ""}`, "err");
  await pollHooks();
}

let hooksBusy = false;
async function pollHooks() {
  const hook = state.webhook;
  if (!hook || hooksBusy) return;
  hooksBusy = true;
  try {
    const [d, rx] = await Promise.all([
      api("GET", `/webhook-deliveries?endpoint_id=${hook.endpointId}&limit=15`),
      api("GET", `/demo/sinks/${hook.sinkToken}/requests`),
    ]);
    if (d.status === 404 || rx.status === 404) {
      state.webhook = null;
      save();
      renderHooksSetup();
      return;
    }
    if (d.ok) renderDeliveries(d.data.data);
    if (rx.ok) await renderReceived(rx.data.slice(0, 15), hook.secret);
  } finally {
    hooksBusy = false;
  }
}

function renderDeliveries(list) {
  $("#hooks-dot").hidden = !list.some((d) => d.status === "pending" && d.attempts > 0);
  const now = Date.now();
  $("#deliveries").replaceChildren(
    ...list.map((d) => {
      let when = "";
      if (d.status === "pending") {
        const s = Math.max(0, Math.ceil((Date.parse(d.next_attempt_at) - now) / 1000));
        when = d.attempts === 0 ? "queued" : s > 0 ? `retry in ${s}s` : "retrying…";
      } else if (d.status === "delivered") {
        when = `in ${Math.max(0, Date.parse(d.delivered_at) - Date.parse(d.created_at))} ms`;
      }
      return h(
        "li",
        { class: `dl${d.status === "pending" && d.attempts > 0 ? " fresh-attempt" : ""}` },
        h("div", { class: "dl-top" }, h("span", { class: "dl-type" }, d.event_type), h("span", { class: `status status-${d.status}` }, d.status)),
        h(
          "div",
          { class: "dl-meta" },
          h("span", {}, "attempts ", h("b", {}, String(d.attempts))),
          d.last_status_code ? h("span", { class: `code code-${String(d.last_status_code)[0]}` }, d.last_status_code) : null,
          d.last_error && d.status !== "delivered" ? h("span", { title: d.last_error }, d.last_error.slice(0, 40)) : null,
          when ? h("span", {}, when) : null,
          d.status === "failed" && d.last_error !== "endpoint disabled"
            ? h("button", { class: "mini", type: "button", onclick: () => retryDelivery(d.id) }, "retry")
            : null,
        ),
      );
    }),
  );
}

async function renderReceived(list, secret) {
  for (const r of list) {
    if (!verified.has(r.id)) verified.set(r.id, await verifySignature(secret, r.headers["zerosum-signature"], r.body));
  }
  const sigLabel = { ok: "✓ signature", bad: "✕ signature", na: "signature n/a" };
  $("#received").replaceChildren(
    ...list.map((r) => {
      let event = null;
      try {
        event = JSON.parse(r.body);
      } catch {}
      const state_ = verified.get(r.id);
      return h(
        "li",
        { class: "rx" },
        h(
          "div",
          { class: "rx-top" },
          h("span", { class: `code code-${String(r.responded_with)[0]}`, title: "what the receiver answered" }, r.responded_with),
          h("span", { class: "rx-type" }, r.headers["zerosum-event-type"] ?? "?"),
          h("span", { class: `sig sig-${state_}`, title: "HMAC-SHA256 checked in your browser with the endpoint secret" }, sigLabel[state_]),
        ),
        h(
          "div",
          { class: "rx-meta" },
          h("span", {}, `attempt ${r.headers["zerosum-delivery-attempt"] ?? "?"}`),
          h("span", {}, `event ${tail(r.headers["zerosum-event-id"])}`),
          h("span", {}, timeFmt.format(new Date(r.received_at))),
        ),
        event ? h("details", {}, h("summary", {}, "payload"), jsonView(event)) : null,
      );
    }),
  );
}

// ------------------------------------------------------------------------- sandbox
async function createSandbox() {
  const button = $("#create-sandbox");
  const steps = $("#onboard-steps");
  const error = $("#onboard-error");
  error.hidden = true;
  button.disabled = true;
  const plan = [
    "Creating your tenant and API key",
    "Opening a bank account and three wallets",
    "Depositing $500 for Alice and $120 for Bob",
    "Bob pays Alice back $20",
    "Placing a $35 hold for Alice at the merchant",
  ];
  steps.replaceChildren(...plan.map((text) => h("li", { class: "todo" }, text)));
  const mark = (i, cls) => (steps.children[i].className = cls);

  const fail = (r, what) => {
    let message = `${what} failed: ${r.data?.detail ?? `HTTP ${r.status}`}`;
    if (r.status === 429) {
      const wait = Number(r.headers?.get("Retry-After") ?? 60);
      message = `Too many sandboxes from your network. Try again in about ${Math.ceil(wait / 60)} min.`;
    }
    error.textContent = message;
    error.hidden = false;
    button.disabled = false;
    throw new Error(message);
  };

  try {
    mark(0, "active");
    $("#wire").replaceChildren(); // a new sandbox starts a new story
    const r = await api("POST", "/sandbox", { auth: false });
    if (!r.ok) fail(r, "Creating the sandbox");
    resetView();
    state.key = r.data.api_key.key;
    state.prefix = r.data.api_key.prefix;
    showKey();
    mark(0, "done");

    mark(1, "active");
    const open = async (role, name, normal_balance) => {
      const res = await api("POST", "/accounts", { body: { name, currency: CURRENCY, normal_balance } });
      if (!res.ok) fail(res, `Creating ${name}`);
      state.roles[role] = res.data.id;
    };
    await open("cash", "Cash at bank", "debit");
    await open("alice", "Alice", "credit");
    await open("bob", "Bob", "credit");
    await open("merchant", "Coffee Co.", "credit");
    save();
    mark(1, "done");

    const pay = async (from, to, amount, description) => {
      const res = await api("POST", "/transfers", {
        body: { debit_account_id: state.roles[from], credit_account_id: state.roles[to], amount, currency: CURRENCY, description },
        idem: newKey(),
      });
      if (!res.ok) fail(res, description);
    };
    mark(2, "active");
    await pay("cash", "alice", 50000, "Deposit");
    await pay("cash", "bob", 12000, "Deposit");
    mark(2, "done");
    mark(3, "active");
    await pay("bob", "alice", 2000, "Dinner split");
    mark(3, "done");
    mark(4, "active");
    const hold = await api("POST", "/holds", {
      body: {
        debit_account_id: state.roles.alice,
        credit_account_id: state.roles.merchant,
        amount: 3500,
        currency: CURRENCY,
        expires_in_seconds: 600,
        description: "Card pre-authorization",
      },
      idem: newKey(),
    });
    if (!hold.ok) fail(hold, "Placing the hold");
    trackHold(hold.data);
    mark(4, "done");

    await enterConsole();
    toast("Sandbox ready. Everything you do here goes through the public API.");
  } catch (err) {
    console.error(err);
  }
}

// Forget everything about the previous sandbox, on screen and in memory.
function resetView() {
  Object.assign(state, { roles: {}, holds: [], accounts: [], byId: new Map(), selected: null, entriesCursor: null, lastTransfer: null, webhook: null });
  verified.clear();
  for (const sel of ["#deliveries", "#received"]) $(sel).replaceChildren();
  $("#hooks-fail-state").textContent = "";
  renderHooksSetup();
  state.holdData.clear();
  state.seenEntries.clear();
  cards.clear();
  invPrev = { debits: 0, credits: 0 };
  for (const sel of ["#account-list", "#entries", "#holds", "#race-result", "#race-status"]) $(sel).replaceChildren();
  for (const sel of ["#transfer-result", "#hold-result", "#idem-result"]) {
    $(sel).replaceChildren();
    $(sel).className = "result";
  }
  $("#idem-panel").hidden = true;
  $("#ledger-account").textContent = "";
  $("#entries-more").hidden = true;
}

function showKey() {
  $("#keychip").hidden = false;
  $("#key-prefix").textContent = `${state.prefix}…`;
  $("#new-sandbox").hidden = false;
}

async function enterConsole() {
  if (!(await refreshAccounts())) return false;
  $("#onboard").hidden = true;
  const t = $("#transfer-form");
  setSelect(t, "debit", state.roles.bob);
  setSelect(t, "credit", state.roles.alice);
  const hf = $("#hold-form");
  setSelect(hf, "debit", state.roles.alice);
  setSelect(hf, "credit", state.roles.merchant);
  await loadHolds();
  renderHooksSetup();
  await selectAccount(state.roles.alice ?? state.accounts[0]?.id);
  return true;
}

function showOnboard(message) {
  $("#onboard").hidden = false;
  $("#onboard-cancel").hidden = !state.key;
  $("#onboard-steps").replaceChildren();
  $("#create-sandbox").disabled = false;
  const error = $("#onboard-error");
  error.hidden = !message;
  error.textContent = message ?? "";
}

function sandboxGone() {
  localStorage.removeItem(STORE);
  state.key = null;
  $("#keychip").hidden = true;
  showOnboard("That sandbox's API key no longer works. Create a fresh one.");
}

// -------------------------------------------------------------------------- wiring
function bindTabs() {
  const tabs = $$(".tab");
  const activate = (tab) => {
    for (const t of tabs) {
      const on = t === tab;
      t.setAttribute("aria-selected", String(on));
      t.tabIndex = on ? 0 : -1;
      $(`#${t.getAttribute("aria-controls")}`).hidden = !on;
    }
  };
  tabs.forEach((tab, i) => {
    tab.addEventListener("click", () => activate(tab));
    tab.addEventListener("keydown", (ev) => {
      const delta = ev.key === "ArrowRight" ? 1 : ev.key === "ArrowLeft" ? -1 : 0;
      if (!delta) return;
      const next = tabs[(i + delta + tabs.length) % tabs.length];
      next.focus();
      activate(next);
    });
  });
  activate(tabs[0]);
}

function bind() {
  bindTabs();
  $("#transfer-form").elements.key.value = newKey();
  $("#regen-key").addEventListener("click", () => ($("#transfer-form").elements.key.value = newKey()));
  $("#transfer-form").addEventListener("submit", submitTransfer);
  $("#retry-same").addEventListener("click", () => retryTransfer(false));
  $("#retry-tweaked").addEventListener("click", () => retryTransfer(true));
  $("#hold-form").addEventListener("submit", submitHold);
  $("#race-form").addEventListener("submit", runRace);
  const range = $("#race-form").elements.attempts;
  range.addEventListener("input", () => {
    $("#attempts-out").textContent = range.value;
    $("#race-btn-label").textContent = `Fire ${range.value} at once`;
    $(".tab-badge").textContent = `${range.value}×`;
  });
  $("#entries-more").addEventListener("click", () => loadEntries(false));
  $("#create-sandbox").addEventListener("click", createSandbox);
  $("#new-sandbox").addEventListener("click", () => showOnboard());
  $("#onboard-cancel").addEventListener("click", () => ($("#onboard").hidden = true));
  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape" && state.key && !$("#onboard").hidden) $("#onboard").hidden = true;
  });
  $("#copy-key").addEventListener("click", () => copy(state.key, "API key copied"));
  $("#show-reads").addEventListener("change", (ev) => {
    for (const el of $$(".wire-item.is-read")) el.classList.toggle("show", ev.target.checked);
  });
  $("#clear-wire").addEventListener("click", () => $("#wire").replaceChildren());

  const toggle = $("#toggle-new-account");
  const form = $("#new-account");
  toggle.addEventListener("click", () => {
    form.hidden = !form.hidden;
    toggle.setAttribute("aria-expanded", String(!form.hidden));
    if (!form.hidden) form.elements.name.focus();
  });
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const body = {
      name: form.elements.name.value.trim(),
      currency: CURRENCY,
      normal_balance: form.elements.kind.value,
      allow_overdraft: form.elements.overdraft.checked,
    };
    const r = await api("POST", "/accounts", { body });
    if (!r.ok) return toast(`${r.data?.title ?? "Failed"}: ${r.data?.detail ?? ""}`, "err");
    form.reset();
    form.hidden = true;
    toggle.setAttribute("aria-expanded", "false");
    await refreshAccounts();
    await selectAccount(r.data.id);
    toast(`Opened ${r.data.name}`);
  });

  $("#hooks-create").addEventListener("click", createTestEndpoint);
  $("#hooks-fail").addEventListener("click", failNext);
  $("#hooks-copy-secret").addEventListener("click", () => copy(state.webhook.secret, "Signing secret copied"));
  setInterval(() => {
    if (state.key && state.webhook && !document.hidden) pollHooks();
  }, 1500);
  setInterval(tickHolds, 250);
  setInterval(() => {
    if (state.key && !document.hidden) pollHolds();
  }, 3000);
}

async function boot() {
  bind();
  const saved = load();
  if (saved?.key) {
    Object.assign(state, { key: saved.key, prefix: saved.prefix, roles: saved.roles ?? {}, holds: saved.holds ?? [], webhook: saved.webhook ?? null });
    showKey();
    if (await enterConsole()) return;
    if (!state.key) return; // sandboxGone() already showed the onboarding
  }
  showOnboard();
}

boot();
