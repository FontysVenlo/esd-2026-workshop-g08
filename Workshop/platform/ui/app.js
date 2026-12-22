/* Backstage control room */
"use strict";

const GATEWAY = `${location.protocol}//${location.hostname}:7071`;
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

const S = {
  skew: 0,
  windowS: 30,
  paused: false,
  pausedAt: 0,
  functions: {},
  levels: [],
  current: Number(localStorage.getItem("level") ?? 0),
  inv: new Map(),
  inst: new Map(),
  throttles: [],
  deploys: [],
  deploy: null,
  checkOut: {},
  checking: null,
  selected: null,
  logs: [],
  answers: JSON.parse(localStorage.getItem("answers") || "{}"),
  feedback: {},
  solutionOpen: {},
  progressKey: "",
  totals: {},
  instances: [],
  sampleEventId: "EV-1234",
  freshPass: null,
};
const now = () => Date.now() + S.skew;
const viewNow = () => (S.paused ? S.pausedAt : now());

/* ================================================================ data */
async function api(path, opts = {}) {
  const r = await fetch(path, { headers: { "Content-Type": "application/json" }, ...opts });
  if (!r.ok) throw new Error(`${r.status} ${await r.text()}`);
  return r.json();
}

async function loadState(initial = false) {
  let st;
  try {
    st = await api("/_api/state");
  } catch {
    $("#deploy").className = "deploy bad";
    $("#deploy-text").textContent = "platform offline";
    return;
  }
  S.skew = st.now - Date.now();
  S.functions = st.functions || {};
  S.levels = st.levels || [];
  S.totals = st.totals || {};
  S.instances = st.instances || [];
  S.deploy = st.deploy;
  if (initial) {
    for (const i of S.instances) {
      if (!S.inst.has(i.id)) S.inst.set(i.id, { id: i.id, fn: i.fn, created: i.created, ended: null });
    }
  }
  renderMeters();
  renderDeploy();
  renderLevelNav();
  renderRoutes();
  renderLogFilter();
  const key = JSON.stringify(S.levels.map((l) => l.progress));
  if (key !== S.progressKey) {
    S.progressKey = key;
    renderLevel();
  }
  if ($('[data-pane="services"]').classList.contains("on")) renderServices();
}

async function loadHistory() {
  const { records } = await api("/_api/history");
  for (const r of records) {
    if (r.status === "throttled") {
      S.throttles.push({ fn: r.fn, ts: r.start });
      continue;
    }
    S.inv.set(r.id, {
      id: r.id, fn: r.fn, instance: r.instance, start: r.start, end: r.end, cold: r.cold,
      initEnd: r.cold ? r.start + r.init_ms : null, status: r.status, trigger: r.trigger,
      init_ms: r.init_ms, duration_ms: r.duration_ms, summary: r.summary,
    });
    if (r.instance) {
      const alive = S.instances.find((i) => i.id === r.instance);
      const cur = S.inst.get(r.instance) || { id: r.instance, fn: r.fn, created: r.start, ended: alive ? null : r.end };
      cur.created = Math.min(cur.created, r.start);
      if (!alive) cur.ended = Math.max(cur.ended || 0, r.end || r.start);
      S.inst.set(r.instance, cur);
    }
  }
}

/* ================================================================ live events */
function connect() {
  const es = new EventSource("/_api/stream");
  es.onmessage = (m) => {
    for (const ev of JSON.parse(m.data)) handle(ev);
  };
  es.onerror = () => {
    $("#deploy").className = "deploy bad";
    $("#deploy-text").textContent = "reconnecting…";
  };
  es.onopen = () => loadState();
}

let servicesTimer = null;
function handle(ev) {
  switch (ev.type) {
    case "invoke": {
      if (ev.event === "start") {
        S.inv.set(ev.id, { id: ev.id, fn: ev.fn, instance: ev.instance, start: ev.ts, end: null, cold: ev.cold,
          initEnd: null, status: "running", trigger: ev.trigger, summary: ev.summary });
        if (ev.instance && !S.inst.has(ev.instance)) S.inst.set(ev.instance, { id: ev.instance, fn: ev.fn, created: ev.ts, ended: null });
      } else if (ev.event === "init_done") {
        const v = S.inv.get(ev.id);
        if (v) v.initEnd = v.start + ev.init_ms;
      } else if (ev.event === "end") {
        const v = S.inv.get(ev.id) || { id: ev.id, fn: ev.fn };
        Object.assign(v, { start: ev.start, end: ev.ts, cold: ev.cold, instance: ev.instance, status: ev.status,
          init_ms: ev.init_ms, duration_ms: ev.duration_ms, trigger: ev.trigger, summary: ev.summary,
          initEnd: ev.cold ? ev.start + ev.init_ms : null, statusCode: ev.statusCode, gbs: ev.gbs });
        S.inv.set(ev.id, v);
      }
      break;
    }
    case "instance":
      if (ev.event === "spawn") {
        const cur = S.inst.get(ev.id) || { id: ev.id, fn: ev.fn, created: ev.ts };
        cur.ended = null;
        S.inst.set(ev.id, cur);
      } else {
        const cur = S.inst.get(ev.id) || { id: ev.id, fn: ev.fn, created: ev.ts };
        cur.ended = ev.ts;
        cur.reason = ev.reason;
        S.inst.set(ev.id, cur);
      }
      break;
    case "throttle":
      S.throttles.push({ fn: ev.fn, ts: ev.ts });
      break;
    case "deploy":
      S.deploys.push({ ts: ev.ts, ok: ev.ok, version: ev.version });
      onDeploy(ev);
      break;
    case "log":
      S.logs.push(ev);
      if (S.logs.length > 600) S.logs.splice(0, S.logs.length - 600);
      appendLog(ev);
      break;
    case "check_start":
      S.checking = ev.level;
      S.checkOut[ev.level] = [];
      renderCheckBox();
      break;
    case "check":
      (S.checkOut[ev.level] ||= []).push(ev);
      appendCheckLine(ev);
      break;
    case "check_done":
      S.checking = null;
      if (ev.passed) {
        S.freshPass = ev.level;
        toast("ok", `Level ${ev.level} passed`, "Wristband earned. The reference solution is unlocked.");
      }
      loadState().then(renderCheckBox);
      break;
    case "mail":
    case "payment":
    case "queues":
    case "dlq":
      if ($('[data-pane="services"]').classList.contains("on")) {
        clearTimeout(servicesTimer);
        servicesTimer = setTimeout(renderServices, 300);
      }
      break;
  }
}

function onDeploy(ev) {
  const pill = $("#deploy");
  pill.classList.remove("flash");
  void pill.offsetWidth;
  pill.classList.add("flash");
  if (ev.ok) {
    const files = (ev.changed || []).filter((f) => !f.startsWith("."));
    toast("ok", `Deployed v${ev.version}`, files.length && files.length < 6
      ? `${files.join(", ")} changed. Warm instances are retired: the next request is cold.`
      : "All functions deployed.");
    for (const w of ev.warnings || []) toast("warn", "Heads-up", w, 9000);
  } else {
    toast("bad", "Deploy failed", ev.error, 9000);
  }
  loadState();
}

/* ================================================================ topbar */
const fmt = {
  int: (n) => (n ?? 0).toLocaleString("en-US"),
  gbs: (n) => (n < 10 ? n.toFixed(2) : n < 1000 ? n.toFixed(1) : Math.round(n).toLocaleString("en-US")),
  cost: (n) => "$" + (n < 1 ? n.toFixed(5) : n.toFixed(2)),
};
const lastMeters = {};
function renderMeters() {
  const t = S.totals || {};
  const vals = {
    invocations: fmt.int(t.invocations), cold: fmt.int(t.cold), warm: fmt.int(S.instances.length),
    throttles: fmt.int(t.throttles), errors: fmt.int((t.errors || 0) + (t.timeouts || 0)),
    gbs: fmt.gbs(t.gbs || 0), cost: fmt.cost(t.cost || 0),
  };
  for (const [k, v] of Object.entries(vals)) {
    const el = $(`[data-m="${k}"]`);
    if (lastMeters[k] !== v) {
      el.textContent = v;
      el.classList.remove("bump");
      void el.offsetWidth;
      if (lastMeters[k] !== undefined) el.classList.add("bump");
      lastMeters[k] = v;
    }
  }
}

function renderDeploy() {
  const d = S.deploy;
  const pill = $("#deploy");
  const banner = $("#banner");
  if (!d) return;
  if (d.ok) {
    pill.classList.add("ok");
    pill.classList.remove("bad");
    const ago = Math.max(0, Math.round((now() - d.ts) / 1000));
    $("#deploy-text").textContent = `v${d.version} · deployed ${ago < 60 ? ago + "s" : Math.round(ago / 60) + "m"} ago`;
    banner.hidden = true;
  } else {
    pill.classList.add("bad");
    pill.classList.remove("ok");
    $("#deploy-text").textContent = "deploy failed";
    banner.hidden = false;
    banner.innerHTML = `<b>serverless.yml could not be deployed. The previous version is still running.</b>\n${esc(d.error)}`;
  }
  document.body.style.setProperty("--banner-h", banner.hidden ? "0px" : banner.offsetHeight + "px");
  document.body.classList.toggle("has-banner", !banner.hidden);
}
setInterval(renderDeploy, 1000);

/* ================================================================ levels */
function levelState(lv) {
  const p = lv.progress || {};
  if (p.passed) return "done";
  if (p.checked || p.answered) return "half";
  return "";
}

function renderLevelNav() {
  $("#bands").innerHTML = S.levels.map((lv) => `<i class="${levelState(lv) === "done" ? "on" : levelState(lv) === "half" ? "half" : ""}" title="Level ${lv.id}"></i>`).join("");
  $("#level-list").innerHTML = S.levels.map((lv) => `
    <li><button type="button" data-level="${lv.id}" class="${lv.id === S.current ? "on" : ""}">
      <span class="num">${lv.id}</span>
      <span><span class="t">${esc(lv.title)}</span><span class="s">${lv.id === 6 ? "boss level" : esc(lv.time)}</span></span>
      <span class="state ${levelState(lv)}" aria-label="${levelState(lv) || "not started"}"></span>
    </button></li>`).join("");
}
$("#level-list").addEventListener("click", (e) => {
  const b = e.target.closest("[data-level]");
  if (!b) return;
  S.current = Number(b.dataset.level);
  localStorage.setItem("level", S.current);
  renderLevelNav();
  renderLevel();
  $("#level").scrollTop = 0;
});

function renderLevel() {
  const lv = S.levels[S.current];
  const host = $("#level");
  if (!lv) return;
  const p = lv.progress;
  const showQuestions = lv.questions.length && (lv.id === 0 || p.checked);
  host.innerHTML = `
  <div class="level-inner">
    <div class="level-top">
      <div class="big">${lv.id}</div>
      <div>
        <span class="eyebrow">Level ${lv.id} · ${esc(lv.slide)} · ${esc(lv.time)}</span>
        <h1>${esc(lv.title)}</h1>
      </div>
    </div>
    <div class="idea">${esc(lv.idea)}</div>
    <div class="brief">${lv.brief}</div>
    <div class="files">${lv.files.map((f) => `<span class="file">functions/${esc(f)}<button type="button" data-restore="${esc(f)}" title="Put the original starter file back (your version is backed up in functions/.backups)">restore</button></span>`).join("")}</div>
    <ol class="tasks">${lv.tasks.map((t) => `<li>${t}</li>`).join("")}</ol>

    <div class="box" id="check-box"></div>

    ${lv.questions.length ? `
    <div class="box">
      <div class="box-head"><h3>Observation ${lv.questions.length > 1 ? "questions" : "question"}</h3>
        ${p.answered ? '<span class="tag warm">answered</span>' : ""}</div>
      <form class="questions" id="questions">
        ${showQuestions ? lv.questions.map((q) => `
          <div class="q">
            <label for="q-${q.key}">${esc(q.label)}</label>
            <input id="q-${q.key}" name="${q.key}" ${q.kind === "number" ? 'inputmode="decimal"' : ""} autocomplete="off"
              value="${esc((S.answers[lv.id] || {})[q.key] || "")}">
            <div class="fb ${fbClass(lv.id, q.key)}">${esc(((S.feedback[lv.id] || {})[q.key]) || "")}</div>
          </div>`).join("") + `<div class="row" style="margin-top:12px"><button class="primary" type="submit">Submit answers</button></div>`
          : `<p class="muted" style="margin:12px 0 0">Pass the check first. The question is about what happened in <i>your</i> passing run.</p>`}
      </form>
    </div>` : ""}

    ${p.passed ? `
    <div class="passed ${S.freshPass === lv.id ? "fresh" : ""}">
      <span class="wristband">ALL ACCESS</span>
      <p><b>Level ${lv.id} passed.</b> ${lv.id < 6 ? "On to the next one, or open the reference solution to compare." : "You survived the drop. Compare with the reference solution."}</p>
      ${p.has_solution ? `<button type="button" class="ghost" id="sol-btn">${S.solutionOpen[lv.id] ? "Hide" : "Show"} reference solution</button>` : ""}
    </div>
    <div class="box solution" id="solution" ${S.solutionOpen[lv.id] ? "" : "hidden"}></div>` : ""}
  </div>`;
  if (S.freshPass === lv.id) S.freshPass = null;
  renderCheckBox();
  if (p.passed && S.solutionOpen[lv.id]) loadSolution(lv.id);
}

function fbClass(lid, key) {
  const t = (S.feedback[lid] || {})[key] || "";
  return t.startsWith("Correct") ? "good" : t ? "bad" : "";
}

function renderCheckBox() {
  const lv = S.levels[S.current];
  const box = $("#check-box");
  if (!lv || !box) return;
  const running = S.checking === lv.id;
  const busy = S.checking !== null && !running;
  const lines = S.checkOut[lv.id] || [];
  box.innerHTML = `
    <div class="box-head">
      <h3>Automatic check</h3>
      ${lv.progress.checked ? '<span class="tag warm">check passed</span>' : ""}
      <button type="button" class="primary" id="run-check" ${running || busy ? "disabled" : ""}>
        ${running ? "Running…" : busy ? `Level ${S.checking} check running…` : esc(lv.check_label)}</button>
    </div>
    <div class="console" id="console">${lines.map(lineHtml).join("")}</div>`;
  const c = $("#console");
  c.scrollTop = c.scrollHeight;
}
const lineHtml = (ev) => `<div class="${esc(ev.kind)}">${esc(ev.line)}</div>`;
function appendCheckLine(ev) {
  if (ev.level !== S.current) return;
  const c = $("#console");
  if (!c) return;
  c.insertAdjacentHTML("beforeend", lineHtml(ev));
  c.scrollTop = c.scrollHeight;
}

$("#level").addEventListener("click", async (e) => {
  if (e.target.id === "run-check") {
    const lid = S.current;
    S.checkOut[lid] = [];
    e.target.disabled = true;
    const r = await api(`/_api/levels/${lid}/check`, { method: "POST", body: "{}" });
    if (!r.started) {
      toast("warn", "Please wait", r.reason);
      renderCheckBox();
    }
  }
  const restore = e.target.closest("[data-restore]");
  if (restore) {
    const f = restore.dataset.restore;
    if (!confirm(`Put the original starter version of functions/${f} back?\n\nYour current file is copied to functions/.backups first.`)) return;
    await api("/_api/restore", { method: "POST", body: JSON.stringify({ file: f }) });
    toast("ok", "Starter restored", `functions/${f} is back to its original version.`);
  }
  if (e.target.id === "sol-btn") {
    const lid = S.current;
    S.solutionOpen[lid] = !S.solutionOpen[lid];
    $("#solution").hidden = !S.solutionOpen[lid];
    e.target.textContent = `${S.solutionOpen[lid] ? "Hide" : "Show"} reference solution`;
    if (S.solutionOpen[lid]) loadSolution(lid);
  }
});

$("#level").addEventListener("input", (e) => {
  if (!e.target.closest("#questions")) return;
  (S.answers[S.current] ||= {})[e.target.name] = e.target.value;
  localStorage.setItem("answers", JSON.stringify(S.answers));
});

$("#level").addEventListener("submit", async (e) => {
  if (e.target.id !== "questions") return;
  e.preventDefault();
  const lid = S.current;
  const r = await api(`/_api/levels/${lid}/answer`, { method: "POST", body: JSON.stringify(S.answers[lid] || {}) });
  S.feedback[lid] = r.feedback || {};
  if (r.feedback && r.feedback._) toast("warn", "Not yet", r.feedback._);
  if (r.passed) {
    S.freshPass = lid;
    toast("ok", `Level ${lid} passed`, "Wristband earned. The reference solution is unlocked.");
  }
  S.progressKey = "";
  await loadState();
});

async function loadSolution(lid) {
  const host = $("#solution");
  if (!host) return;
  try {
    const { files } = await api(`/_api/levels/${lid}/solution`);
    const md = files.filter((f) => f.name.endsWith(".md"));
    const code = files.filter((f) => !f.name.endsWith(".md"));
    host.innerHTML = `
      <div class="box-head"><h3>Reference solution</h3></div>
      ${md.map((f) => `<div class="expl">${miniMd(f.content)}</div>`).join("")}
      ${code.map((f) => `<div class="codefile"><div class="name">${f.name === "serverless.yml" ? "serverless.yml (snippet)" : "functions/" + esc(f.name)}</div>
        <pre>${f.name.endsWith(".py") ? highlightPy(f.content) : esc(f.content)}</pre></div>`).join("")}`;
  } catch (err) {
    host.innerHTML = `<div class="box-head"><h3>Reference solution</h3></div><p class="muted" style="padding:0 16px">${esc(err.message)}</p>`;
  }
}

function miniMd(src) {
  const inline = (s) => esc(s).replace(/\*\*(.+?)\*\*/g, "<b>$1</b>").replace(/\*(.+?)\*/g, "<i>$1</i>").replace(/`(.+?)`/g, "<code>$1</code>");
  const out = [];
  let list = null;
  let para = [];
  const flush = () => {
    if (para.length) out.push(`<p>${inline(para.join(" "))}</p>`);
    para = [];
  };
  for (const raw of src.split("\n")) {
    const line = raw.trimEnd();
    const li = line.match(/^\s*(?:-|\d+\.)\s+(.*)$/);
    if (li) {
      flush();
      const tag = /^\s*\d/.test(line) ? "ol" : "ul";
      if (!list || list.tag !== tag) {
        if (list) out.push(`</${list.tag}>`);
        list = { tag };
        out.push(`<${tag}>`);
      }
      out.push(`<li>${inline(li[1])}`);
    } else if (!line.trim()) {
      flush();
      if (list) { out.push(`</${list.tag}>`); list = null; }
    } else if (list && /^\s{2,}/.test(raw)) {
      out.push(" " + inline(line.trim()));
    } else {
      if (list) { out.push(`</${list.tag}>`); list = null; }
      para.push(line.trim());
    }
  }
  flush();
  if (list) out.push(`</${list.tag}>`);
  return out.join("");
}

function highlightPy(src) {
  const re = /(#[^\n]*)|([rbfu]{0,2}"""[\s\S]*?"""|[rbfu]{0,2}"(?:\\.|[^"\\\n])*"|[rbfu]{0,2}'(?:\\.|[^'\\\n])*')|\b(def|return|import|from|for|in|if|elif|else|not|and|or|is|None|True|False|global|with|as|try|except|raise|while|break|continue|lambda|class|pass)\b|\b(\d+(?:\.\d+)?)\b|\b([a-zA-Z_]\w*)(?=\()/g;
  let out = "";
  let last = 0;
  for (const m of src.matchAll(re)) {
    out += esc(src.slice(last, m.index));
    const cls = m[1] ? "c" : m[2] ? "s" : m[3] ? "k" : m[4] ? "n" : "f";
    out += `<span class="tok-${cls}">${esc(m[0])}</span>`;
    last = m.index + m[0].length;
  }
  return out + esc(src.slice(last));
}

/* ================================================================ timeline */
const canvas = $("#timeline");
const ctx = canvas.getContext("2d");
const LABEL_W = 178;
const HEAD_H = 24;
const LANE_H = 20;
const AXIS_H = 22;
let hits = [];
let colors = {};

function readColors() {
  colors = {
    bg: css("--bg"), line: css("--line"), line2: css("--line-2"), text: css("--text"), muted: css("--muted"),
    faint: css("--faint"), amber: css("--amber"), mint: css("--mint"), violet: css("--violet"), red: css("--red"),
    orange: css("--orange"), lime: css("--lime"), panel: css("--panel"),
  };
}

let stripe = null;
function stripePattern() {
  if (stripe) return stripe;
  const c = document.createElement("canvas");
  c.width = c.height = 8;
  const g = c.getContext("2d");
  g.fillStyle = colors.amber;
  g.fillRect(0, 0, 8, 8);
  g.strokeStyle = "#a76a10";
  g.lineWidth = 2.2;
  for (let i = -8; i <= 16; i += 6) {
    g.beginPath();
    g.moveTo(i, 8);
    g.lineTo(i + 8, 0);
    g.stroke();
  }
  stripe = ctx.createPattern(c, "repeat");
  return stripe;
}

function buildRows(t0, t1) {
  const fnOrder = Object.keys(S.functions);
  const byFn = new Map();
  for (const inst of S.inst.values()) {
    const visible = !inst.ended || inst.ended >= t0;
    if (!visible) continue;
    if (!byFn.has(inst.fn)) byFn.set(inst.fn, []);
    byFn.get(inst.fn).push(inst);
  }
  const thrByFn = new Map();
  for (const t of S.throttles) {
    if (t.ts < t0 || t.ts > t1) continue;
    if (!thrByFn.has(t.fn)) thrByFn.set(t.fn, []);
    thrByFn.get(t.fn).push(t.ts);
  }
  const fns = [...new Set([...fnOrder, ...byFn.keys(), ...thrByFn.keys()])].filter((f) => byFn.has(f) || thrByFn.has(f));
  const rows = [];
  for (const fn of fns) {
    const insts = (byFn.get(fn) || []).sort((a, b) => a.created - b.created);
    rows.push({ kind: "fn", fn, throttles: thrByFn.get(fn) || [], count: insts.filter((i) => !i.ended).length });
    for (const inst of insts) rows.push({ kind: "inst", fn, inst });
  }
  return rows;
}

function draw() {
  requestAnimationFrame(draw);
  if (!colors.bg) readColors();
  const body = $("#stage-body");
  const W = body.clientWidth;
  const t1 = viewNow();
  const t0 = t1 - S.windowS * 1000;
  const rows = buildRows(t0, t1);
  let H = AXIS_H + 8;
  for (const r of rows) H += r.kind === "fn" ? HEAD_H : LANE_H;
  H = Math.max(H, body.clientHeight);
  const dpr = window.devicePixelRatio || 1;
  if (canvas.width !== Math.round(W * dpr) || canvas.height !== Math.round(H * dpr)) {
    canvas.width = Math.round(W * dpr);
    canvas.height = Math.round(H * dpr);
    canvas.style.height = H + "px";
  }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
  $("#stage-empty").hidden = rows.length > 0;

  const x0 = LABEL_W;
  const x1 = W - 14;
  const X = (t) => x0 + ((t - t0) / (t1 - t0)) * (x1 - x0);

  // grid + axis
  const step = S.windowS <= 15 ? 2500 : S.windowS <= 30 ? 5000 : S.windowS <= 60 ? 10000 : 20000;
  ctx.font = "10.5px 'JetBrains Mono', monospace";
  ctx.textAlign = "center";
  for (let k = 0; k <= S.windowS * 1000; k += step) {
    const x = X(t1 - k);
    ctx.strokeStyle = colors.line;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(Math.round(x) + 0.5, AXIS_H);
    ctx.lineTo(Math.round(x) + 0.5, H);
    ctx.stroke();
    ctx.fillStyle = colors.faint;
    ctx.fillText(k === 0 ? (S.paused ? "paused" : "now") : `-${k / 1000}s`, Math.min(x, x1 - 16), 14);
  }

  // deploy markers
  for (const d of S.deploys) {
    if (d.ts < t0) continue;
    const x = X(d.ts);
    ctx.strokeStyle = d.ok ? colors.lime : colors.red;
    ctx.setLineDash([3, 4]);
    ctx.globalAlpha = 0.7;
    ctx.beginPath();
    ctx.moveTo(x, AXIS_H - 2);
    ctx.lineTo(x, H);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.globalAlpha = 1;
    ctx.fillStyle = d.ok ? colors.lime : colors.red;
    ctx.textAlign = "left";
    ctx.fillText(d.ok ? `deploy v${d.version}` : "deploy failed", x + 4, AXIS_H + 10);
    ctx.textAlign = "center";
  }

  hits = [];
  let y = AXIS_H + 4;
  const laneY = new Map();
  for (const r of rows) {
    if (r.kind === "fn") {
      ctx.fillStyle = "rgba(255,255,255,0.025)";
      ctx.fillRect(0, y, W, HEAD_H);
      ctx.textAlign = "left";
      ctx.font = "600 12px 'JetBrains Mono', monospace";
      ctx.fillStyle = colors.text;
      ctx.fillText(r.fn, 12, y + 16);
      const fw = ctx.measureText(r.fn).width;
      ctx.font = "10.5px 'JetBrains Mono', monospace";
      ctx.fillStyle = colors.muted;
      ctx.fillText(`${r.count} warm`, 18 + fw, y + 16);
      for (const ts of r.throttles) {
        const x = X(ts);
        ctx.fillStyle = colors.red;
        ctx.beginPath();
        ctx.moveTo(x - 4, y + 5);
        ctx.lineTo(x + 4, y + 5);
        ctx.lineTo(x, y + 13);
        ctx.closePath();
        ctx.fill();
        hits.push({ x: x - 5, y: y + 3, w: 10, h: 12, throttle: { fn: r.fn, ts } });
      }
      y += HEAD_H;
    } else {
      const inst = r.inst;
      laneY.set(inst.id, y);
      const alive = !inst.ended;
      ctx.textAlign = "left";
      ctx.font = "11px 'JetBrains Mono', monospace";
      const busy = alive && [...S.inv.values()].some((v) => v.instance === inst.id && !v.end);
      ctx.fillStyle = !alive ? colors.faint : busy ? colors.mint : colors.muted;
      ctx.beginPath();
      ctx.arc(24, y + LANE_H / 2, 3.2, 0, Math.PI * 2);
      ctx.fill();
      ctx.fillStyle = alive ? colors.muted : colors.faint;
      ctx.fillText(inst.id, 34, y + 14);
      if (!alive && inst.reason) {
        ctx.fillStyle = colors.faint;
        ctx.font = "10px 'JetBrains Mono', monospace";
        ctx.fillText(inst.reason, 104, y + 14);
      }
      // lifetime line
      const ls = Math.max(X(inst.created), x0);
      const le = inst.ended ? X(inst.ended) : x1;
      if (le > x0) {
        ctx.strokeStyle = alive ? colors.line2 : colors.line;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(ls, y + LANE_H / 2 + 0.5);
        ctx.lineTo(le, y + LANE_H / 2 + 0.5);
        ctx.stroke();
        if (inst.ended && le >= x0) {
          ctx.strokeStyle = colors.faint;
          ctx.beginPath();
          ctx.moveTo(le - 3, y + 6); ctx.lineTo(le + 3, y + 14);
          ctx.moveTo(le + 3, y + 6); ctx.lineTo(le - 3, y + 14);
          ctx.stroke();
        }
      }
      y += LANE_H;
    }
  }

  // invocation bars
  for (const v of S.inv.values()) {
    const end = v.end || t1;
    if (end < t0 || !v.instance || !laneY.has(v.instance)) continue;
    const ly = laneY.get(v.instance) + 3;
    const bh = LANE_H - 6;
    const xs = Math.max(X(v.start), x0);
    const initEnd = v.cold ? (v.initEnd || (v.end ? v.end : t1)) : v.start;
    const xi = Math.max(X(initEnd), x0);
    const xe = Math.max(X(end), xs + 2);
    if (v.cold && xi > xs) {
      ctx.fillStyle = stripePattern();
      ctx.fillRect(xs, ly, xi - xs, bh);
    }
    if (xe > xi) {
      let col = v.trigger === "queue" ? colors.violet : colors.mint;
      if (["error", "crashed", "init_error"].includes(v.status)) col = colors.red;
      if (v.status === "timeout") col = colors.orange;
      ctx.fillStyle = col;
      if (!v.end) {
        ctx.shadowColor = col;
        ctx.shadowBlur = 10;
      }
      ctx.fillRect(xi, ly, Math.max(xe - xi, 2), bh);
      ctx.shadowBlur = 0;
    }
    if (v.status === "timeout" && v.end) {
      ctx.strokeStyle = colors.bg;
      ctx.lineWidth = 2;
      ctx.beginPath();
      ctx.moveTo(xe - 7, ly + 2); ctx.lineTo(xe - 2, ly + bh - 2);
      ctx.moveTo(xe - 2, ly + 2); ctx.lineTo(xe - 7, ly + bh - 2);
      ctx.stroke();
    }
    if (S.selected === v.id) {
      ctx.strokeStyle = colors.text;
      ctx.lineWidth = 1.5;
      ctx.strokeRect(xs - 1.5, ly - 1.5, xe - xs + 3, bh + 3);
    }
    hits.push({ x: xs, y: ly, w: Math.max(xe - xs, 4), h: bh, inv: v });
  }

  // prune old data
  const keep = now() - 125000;
  if (Math.random() < 0.02) {
    for (const [id, v] of S.inv) if ((v.end || Infinity) < keep && id !== S.selected) S.inv.delete(id);
    for (const [id, i] of S.inst) if (i.ended && i.ended < keep) S.inst.delete(id);
    S.throttles = S.throttles.filter((t) => t.ts > keep);
    S.deploys = S.deploys.filter((d) => d.ts > keep);
  }
}

function hitAt(e) {
  const r = canvas.getBoundingClientRect();
  const x = e.clientX - r.left;
  const y = e.clientY - r.top;
  for (let i = hits.length - 1; i >= 0; i--) {
    const h = hits[i];
    if (x >= h.x - 2 && x <= h.x + h.w + 2 && y >= h.y - 2 && y <= h.y + h.h + 2) return { h, x, y };
  }
  return null;
}

canvas.addEventListener("mousemove", (e) => {
  const tip = $("#tip");
  const hit = hitAt(e);
  canvas.style.cursor = hit && hit.h.inv ? "pointer" : "default";
  if (!hit) { tip.hidden = true; return; }
  let html;
  if (hit.h.throttle) {
    html = `<b>throttled</b> · ${esc(hit.h.throttle.fn)}<br>concurrency limit reached: the client got a 429`;
  } else {
    const v = hit.h.inv;
    const dur = v.end ? `${Math.round(v.duration_ms ?? v.end - v.start)} ms` : "running…";
    html = `<b>${esc(v.fn)}</b> · ${esc(v.instance)} · ${v.cold ? "COLD" : "warm"}<br>${esc(v.summary || v.trigger)}<br>`
      + (v.cold ? `init ${v.init_ms != null ? Math.round(v.init_ms) + " ms" : "…"} · ` : "")
      + `invoke ${dur} · ${esc(v.status)}${v.statusCode ? " " + v.statusCode : ""}`;
  }
  tip.innerHTML = html;
  tip.hidden = false;
  const bw = $("#stage-body").clientWidth;
  tip.style.left = Math.min(hit.x + 14, bw - tip.offsetWidth - 8) + "px";
  tip.style.top = hit.y + 16 + "px";
});
canvas.addEventListener("mouseleave", () => ($("#tip").hidden = true));
canvas.addEventListener("click", (e) => {
  const hit = hitAt(e);
  if (hit && hit.h.inv) inspect(hit.h.inv.id);
});

$("#window-seg").addEventListener("click", (e) => {
  const b = e.target.closest("[data-w]");
  if (!b) return;
  S.windowS = Number(b.dataset.w);
  $$("#window-seg button").forEach((x) => x.classList.toggle("on", x === b));
});
$("#pause").addEventListener("click", (e) => {
  S.paused = !S.paused;
  S.pausedAt = now();
  e.target.textContent = S.paused ? "Resume" : "Pause";
  e.target.classList.toggle("on", S.paused);
});

/* ================================================================ rail: tabs */
function showTab(name) {
  $$(".tabs button").forEach((b) => b.classList.toggle("on", b.dataset.tab === name));
  $$(".pane").forEach((p) => p.classList.toggle("on", p.dataset.pane === name));
  if (name === "services") renderServices();
  if (name === "sdk") renderSdk();
  if (name === "logs") renderLogs();
}
$(".tabs").addEventListener("click", (e) => {
  const b = e.target.closest("[data-tab]");
  if (b) showTab(b.dataset.tab);
});

/* ---------------------------------------------------------------- inspect */
async function inspect(id) {
  S.selected = id;
  showTab("inspect");
  const host = $("#inspect");
  host.innerHTML = `<p class="muted">Loading ${esc(id)}…</p>`;
  let r;
  try {
    r = await api(`/_api/records/${id}`);
  } catch {
    const v = S.inv.get(id);
    host.innerHTML = `<p class="muted">${v && !v.end ? "This invocation is still running. Click it again when it has finished." : "This invocation is no longer available."}</p>`;
    return;
  }
  const total = (r.init_ms || 0) + (r.duration_ms || 0);
  const pctInit = total ? (100 * r.init_ms) / total : 0;
  host.innerHTML = `
    <span class="eyebrow">${esc(r.trigger)} invocation</span>
    <div class="inspect-title">${esc(r.fn)}</div>
    <div class="row" style="gap:6px;flex-wrap:wrap">
      <span class="tag ${r.cold ? "cold" : "warm"}">${r.cold ? "COLD START" : "WARM"}</span>
      <span class="status ${statusClass(r)}">${esc(r.status)}${r.statusCode ? " · " + r.statusCode : ""}</span>
    </div>
    ${total ? `<div class="bar-viz"><div class="i" style="width:${pctInit}%"></div><div class="v" style="width:${100 - pctInit}%"></div></div>` : ""}
    <dl class="kv">
      <dt>request id</dt><dd>${esc(r.id)}</dd>
      <dt>instance</dt><dd>${esc(r.instance || "-")}</dd>
      <dt>event</dt><dd>${esc(r.summary)}</dd>
      <dt>INIT</dt><dd>${r.cold ? Math.round(r.init_ms) + " ms" : "- (warm: reused instance)"}</dd>
      <dt>invoke</dt><dd>${Math.round(r.duration_ms)} ms</dd>
      <dt>memory</dt><dd>${r.memory} MB</dd>
      <dt>billed</dt><dd>${(r.gbs ?? 0).toFixed(4)} GB-s  (${(r.memory / 1024).toFixed(3)} GB × ${(total / 1000).toFixed(3)} s)</dd>
      ${r.error ? `<dt>error</dt><dd style="color:var(--red)">${esc(r.error)}</dd>` : ""}
    </dl>
    <span class="lbl">Logs</span>
    <div class="loglines">${r.logs.length ? r.logs.map(esc).join("\n") : '<span class="muted">(no output)</span>'}</div>`;
}
const statusClass = (r) => (r.status === "ok" ? (r.statusCode >= 500 ? "s5" : r.statusCode >= 400 ? "s4" : "s2") : "s5");

/* ---------------------------------------------------------------- logs */
function logLine(ev) {
  const t = new Date(ev.ts - S.skew).toLocaleTimeString("en-GB");
  return `<div data-inv="${esc(ev.invocation || "")}"><span class="tm">${t}</span> <span class="fn">${esc(ev.fn)}</span> <span class="in">${esc(ev.instance)}</span> ${esc(ev.line)}</div>`;
}
function renderLogs() {
  const f = $("#log-filter").value;
  const host = $("#logs");
  host.innerHTML = S.logs.filter((l) => !f || l.fn === f).slice(-400).map(logLine).join("");
  host.parentElement.scrollTop = host.parentElement.scrollHeight;
}
function appendLog(ev) {
  const pane = $('[data-pane="logs"]');
  if (!pane.classList.contains("on")) {
    const tab = $('[data-tab="logs"]');
    if (!tab.querySelector(".dot")) tab.insertAdjacentHTML("beforeend", '<span class="dot"></span>');
    return;
  }
  const f = $("#log-filter").value;
  if (f && ev.fn !== f) return;
  const stick = pane.scrollTop + pane.clientHeight >= pane.scrollHeight - 30;
  $("#logs").insertAdjacentHTML("beforeend", logLine(ev));
  if (stick) pane.scrollTop = pane.scrollHeight;
}
$('[data-tab="logs"]').addEventListener("click", (e) => e.currentTarget.querySelector(".dot")?.remove());
$("#log-filter").addEventListener("change", renderLogs);
$("#log-clear").addEventListener("click", () => { S.logs = []; renderLogs(); });
$("#logs").addEventListener("click", (e) => {
  const d = e.target.closest("[data-inv]");
  if (d && d.dataset.inv) inspect(d.dataset.inv);
});
function renderLogFilter() {
  const sel = $("#log-filter");
  const cur = sel.value;
  const names = Object.keys(S.functions);
  const key = names.join(",");
  if (sel.dataset.key === key) return;
  sel.dataset.key = key;
  sel.innerHTML = `<option value="">all functions</option>` + names.map((n) => `<option ${n === cur ? "selected" : ""}>${esc(n)}</option>`).join("");
}

/* ---------------------------------------------------------------- request */
function renderRoutes() {
  const routes = [];
  for (const f of Object.values(S.functions)) for (const r of f.http) routes.push({ ...r, fn: f.name });
  const key = JSON.stringify(routes);
  const host = $("#routes");
  if (host.dataset.key === key) return;
  host.dataset.key = key;
  host.innerHTML = routes.map((r) => `<button type="button" data-m="${r.method}" data-p="${esc(r.path)}" title="${esc(r.fn)}"><b>${r.method}</b> ${esc(r.path)}</button>`).join("")
    || '<span class="muted" style="font-size:12px">No http events deployed.</span>';
}
$("#routes").addEventListener("click", (e) => {
  const b = e.target.closest("[data-p]");
  if (!b) return;
  const samples = { id: S.sampleEventId, section: "B" };
  $("#req-method").value = b.dataset.m === "ANY" ? "GET" : b.dataset.m;
  $("#req-path").value = b.dataset.p.replace(/\{(\w+)\+?\}/g, (_, n) => samples[n] || n);
  const bodies = { "/orders": '{"buyer": "b-1001", "event_id": "' + S.sampleEventId + '", "email": "you@example.com"}', "/drop/buy": '{"buyer": "b-1001"}' };
  if (b.dataset.m === "POST") $("#req-body").value = bodies[b.dataset.p] || "{}";
  else $("#req-body").value = "";
});

$("#req-mode").addEventListener("click", (e) => {
  const b = e.target.closest("[data-mode]");
  if (!b) return;
  $$("#req-mode button").forEach((x) => x.classList.toggle("on", x === b));
  $("#req-http").hidden = b.dataset.mode !== "http";
  $("#req-queue").hidden = b.dataset.mode !== "queue";
});

$("#req-http").addEventListener("submit", async (e) => {
  e.preventDefault();
  const method = $("#req-method").value;
  let path = $("#req-path").value.trim() || "/";
  if (!path.startsWith("/")) path = "/" + path;
  const body = $("#req-body").value.trim();
  const n = Math.min(50, Math.max(1, Number($("#req-repeat").value) || 1));
  const one = async () => {
    const t = performance.now();
    try {
      const r = await fetch(GATEWAY + path, {
        method,
        cache: "no-store", // otherwise the browser queues identical GETs and you never see scale-out
        headers: body ? { "Content-Type": "application/json" } : {},
        body: method === "GET" || method === "DELETE" || !body ? undefined : body,
      });
      const text = await r.text();
      return { status: r.status, ms: performance.now() - t, text, cold: r.headers.get("x-backstage-cold-start"),
        instance: r.headers.get("x-backstage-instance"), id: r.headers.get("x-backstage-request-id") };
    } catch (err) {
      return { status: 0, ms: performance.now() - t, text: String(err) };
    }
  };
  const results = await Promise.all(Array.from({ length: n }, one));
  const host = $("#response");
  const blocks = results.slice(0, 6).map((r) => {
    let pretty = r.text;
    try { pretty = JSON.stringify(JSON.parse(r.text), null, 2); } catch { /* not JSON */ }
    return `<div class="resp">
      <div class="resp-head"><span class="status s${String(r.status)[0]}">${r.status || "ERR"}</span>
        <span>${Math.round(r.ms)} ms</span>
        ${r.cold ? `<span class="tag ${r.cold === "true" ? "cold" : "warm"}">${r.cold === "true" ? "COLD" : "warm"}</span>` : ""}
        <span class="muted">${esc(r.instance || "")}</span>
        ${r.id ? `<a href="#" data-inspect="${esc(r.id)}" style="margin-left:auto">inspect</a>` : ""}</div>
      <pre>${esc(pretty)}</pre></div>`;
  });
  const summary = n > 1 ? `<p class="muted">${n} requests: ${Object.entries(results.reduce((a, r) => ((a[r.status] = (a[r.status] || 0) + 1), a), {})).map(([k, v]) => `${v}× ${k}`).join(", ")}. Showing the first ${Math.min(6, n)}.</p>` : "";
  host.innerHTML = summary + blocks.join("");
});
$("#response").addEventListener("click", (e) => {
  const a = e.target.closest("[data-inspect]");
  if (!a) return;
  e.preventDefault();
  inspect(a.dataset.inspect);
});

$("#req-queue").addEventListener("submit", async (e) => {
  e.preventDefault();
  const r = await api("/_api/queue/send", { method: "POST", body: JSON.stringify({ queue: $("#q-name").value.trim(), body: $("#q-body").value }) });
  $("#response").innerHTML = `<div class="resp"><div class="resp-head"><span class="status s2">queued</span><span class="muted">message ${esc(r.messageId)}</span></div></div>`;
});

/* ---------------------------------------------------------------- services */
async function renderServices() {
  let d;
  try { d = await api("/_api/services"); } catch { return; }
  const q = Object.entries(d.queues);
  const chargesByOrder = {};
  for (const c of d.charges) chargesByOrder[c.order_id] = (chargesByOrder[c.order_id] || 0) + 1;
  const lineup = d.storage["lineup.json"];
  if (lineup.events?.length) S.sampleEventId = lineup.events[0].id;
  const openState = Object.fromEntries($$("#services details").map((x) => [x.dataset.k, x.open]));
  $("#services").innerHTML = `
    <div class="svc"><h4>Queues <small>at-least-once</small></h4>
      ${q.length ? `<table><tr><th>queue</th><th>waiting</th><th>in flight</th><th>DLQ</th><th>consumer</th></tr>
      ${q.map(([n, s]) => `<tr><td>${esc(n)}</td><td class="num">${s.waiting}</td><td class="num">${s.inflight}</td><td class="num ${s.dlq ? "bad" : ""}">${s.dlq}</td><td>${s.consumer ? esc(s.consumer) : '<span class="bad">none</span>'}</td></tr>`).join("")}</table>` : '<p class="muted">No queues yet.</p>'}
    </div>
    <div class="svc"><h4>Key-value store <small>${d.kv_count} keys</small> <button type="button" class="ghost" id="kv-clear" style="height:24px;margin-left:auto;font-size:11px">clear all</button></h4>
      ${d.kv_count ? `<table>${Object.entries(d.kv).slice(0, 60).map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(JSON.stringify(v))}</td></tr>`).join("")}</table>${d.kv_count > 60 ? `<p class="muted">…and ${d.kv_count - 60} more</p>` : ""}` : '<p class="muted">Empty.</p>'}
    </div>
    <div class="svc"><h4>Mail outbox <small>${d.mail.length} sent</small></h4>
      ${d.mail.length ? `<table>${d.mail.slice(-12).reverse().map((m) => `<tr><td>${esc(m.order_id)}</td><td>${esc(m.email)}</td></tr>`).join("")}</table>` : '<p class="muted">Nothing sent yet.</p>'}
    </div>
    <div class="svc"><h4>Payments <small>${d.charges.length} charges</small></h4>
      ${d.charges.length ? `<table><tr><th>order</th><th>amount</th><th>charge</th></tr>${d.charges.slice(-20).reverse().map((c) => `<tr class="${chargesByOrder[c.order_id] > 1 ? "bad" : ""}"><td>${esc(c.order_id)}${chargesByOrder[c.order_id] > 1 ? " ×" + chargesByOrder[c.order_id] : ""}</td><td class="num">€${(c.amount_cents / 100).toFixed(2)}</td><td>${esc(c.charge_id)}</td></tr>`).join("")}</table>` : '<p class="muted">No charges yet.</p>'}
    </div>
    <div class="svc"><h4>Object storage</h4>
      <details data-k="lineup" ${openState.lineup ? "open" : ""}><summary>lineup.json · ${lineup.events.length} shows · rates ${esc(JSON.stringify(lineup.currency_rates))}</summary>
        <table><tr><th>id</th><th>artist</th><th>stage</th><th>€ cents</th></tr>${lineup.events.map((e) => `<tr><td>${esc(e.id)}</td><td>${esc(e.artist)}</td><td>${esc(e.stage)}</td><td class="num">${e.price_eur_cents}</td></tr>`).join("")}</table>
      </details>
      <details data-k="seatmap" ${openState.seatmap ? "open" : ""}><summary>seatmap.json · big object (~400 MB once parsed, ~900 ms to download)</summary>
        <pre>${esc(JSON.stringify(d.storage["seatmap.json"], null, 1))}</pre>
      </details>
    </div>`;
}
$("#services").addEventListener("click", async (e) => {
  if (e.target.id !== "kv-clear") return;
  if (!confirm("Delete every key in the key-value store?")) return;
  await api("/_api/services/kv/clear", { method: "POST", body: "{}" });
  renderServices();
});

/* ---------------------------------------------------------------- sdk docs */
// docstrings are hard-wrapped: join wrapped lines, keep real line breaks (blank lines, "Raises ..." lines)
const unwrap = (d) => (d || "").replace(/\n(?=[a-z(`'"])/g, " ");
let sdkLoaded = false;
async function renderSdk() {
  if (sdkLoaded) return;
  const d = await api("/_api/sdk");
  sdkLoaded = true;
  $("#sdk").innerHTML = `
    <pre class="loglines" style="margin-bottom:16px">from backstage import kv, queue, storage, mail, payments</pre>
    <p class="muted" style="white-space:pre-wrap;font-size:12.5px">${esc(unwrap(d.module_doc.split("\n").slice(4).join("\n").trim()))}</p>
    ${d.services.map((s) => `<div class="sdk-svc"><h4>${esc(s.name)}</h4><p>${esc(unwrap(s.doc))}</p>
      ${s.methods.map((m) => `<div class="sdk-m"><code>${esc(m.signature)}</code><p>${esc(unwrap(m.doc))}</p></div>`).join("")}</div>`).join("")}`;
}

/* ================================================================ toasts */
function toast(kind, title, text, ms = 4500) {
  const el = document.createElement("div");
  el.className = `toast ${kind}`;
  el.innerHTML = `<b>${esc(title)}</b>${esc(text || "")}`;
  $("#toasts").appendChild(el);
  while ($("#toasts").children.length > 4) $("#toasts").firstChild.remove();
  setTimeout(() => { el.classList.add("out"); setTimeout(() => el.remove(), 300); }, ms);
}

/* ================================================================ boot */
(async function boot() {
  await loadState(true);
  try { await loadHistory(); } catch { /* fine */ }
  renderLevel();
  connect();
  requestAnimationFrame(draw);
  setInterval(loadState, 1500);
  api("/_api/services").then((d) => { if (d.storage["lineup.json"].events?.length) S.sampleEventId = d.storage["lineup.json"].events[0].id; }).catch(() => {});
})();
