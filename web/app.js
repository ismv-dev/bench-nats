"use strict";
// Página de la PoC: sin librerías. Sondea la cola (productor) cada 1 s y el
// consumidor cada 2 s. Si el consumidor cae, la cola se sigue graficando
// porque la lee el productor directamente desde JetStream.
//
// Además: escenarios del guion de demostración, registro de acciones y
// cambios de estado (también como marcas en los gráficos), verificación de la
// última prueba en PostgreSQL y lista de mensajes rechazados. Los formularios y
// la última prueba se recuerdan en localStorage; el registro, en sessionStorage.
// Con la pestaña oculta no se sondea.

const WINDOW_MS = 180_000; // 3 min de historia en los gráficos
const GAP_MS = 3_500;      // un hueco mayor corta la línea (p. ej. pestaña oculta)
const $ = (id) => document.getElementById(id);
const fmt = new Intl.NumberFormat("es");
const num = (v) => (v === null || v === undefined ? "–" : fmt.format(v));
const ms = (v) => {
  if (v === null || v === undefined) return "–";
  if (v >= 1000) return `${(v / 1000).toFixed(v >= 10000 ? 1 : 2)} s`;
  return `${v < 10 ? v.toFixed(2) : v.toFixed(1)} ms`;
};
const fmtTick = (v) => fmt.format(Number.isInteger(v) ? v : Math.round(v * 10) / 10);
const msTick = (v) => (v >= 1000 ? `${fmtTick(v / 1000)} s` : `${fmtTick(v)} ms`);
const hora = (t) => new Date(t).toLocaleTimeString("es", { hour12: false });

// ---------- almacenamiento local ----------

function load(storage, key, def) {
  try {
    const v = storage.getItem(key);
    return v === null ? def : JSON.parse(v);
  } catch {
    return def;
  }
}
function save(storage, key, value) {
  try { storage.setItem(key, JSON.stringify(value)); } catch { /* modo privado o cuota llena */ }
}

// ---------- estado ----------

const samples = []; // {t, pending, ackPending, pubRate, confRate, insertRate, latP50, latP95, redelRate, dupRate, qRedel, errRate, nakRate, termRate, maxDelRate, ackRate, commitRate}
let prevCola = null;
let prevMet = null;
let lastQueue = null;
let currentTest = null;                                        // id de la prueba en curso
let lastTest = load(localStorage, "poc-ultima-prueba", null);  // id de la última prueba
let lastSummary = null;
let verif = { id: null, done: false, bad: 0 };
let consumerPaused = false;
let latNow = { p50: null, p95: null };
const emptyRates = () => ({ insertRate: null, redelRate: null, dupRate: null, errRate: null, nakRate: null, termRate: null, maxDelRate: null, ackRate: null, commitRate: null });
let metRates = emptyRates();
const seen = { productor: null, consumidor: null, pg: null, inicio: null, falla: null, rech: null,
                nats: null, bucle: null, durable: null };
let consumoFormInit = false;
let durableFormInit = false;
let actionSeq = 0;           // sube con cada acción: descarta sondeos ya en vuelo
const tracked = new Set();   // pruebas seguidas en esta pestaña (para el registro)

// ---------- utilidades de la API y la página ----------

async function api(method, path, body, timeoutMs = 4000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(path, {
      method,
      headers: body === undefined ? {} : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: ctrl.signal,
      cache: "no-store",
    });
    let data = null;
    const text = await res.text();
    if (text) {
      try { data = JSON.parse(text); } catch { data = { error: text.slice(0, 200) }; }
    }
    return { ok: res.ok, status: res.status, data };
  } catch (e) {
    return { ok: false, status: 0, data: { error: e.name === "AbortError" ? "tiempo de espera agotado" : String(e) } };
  } finally {
    clearTimeout(timer);
  }
}

function errorText(r) {
  if (r.status === 0) return `sin respuesta (${r.data.error})`;
  if (r.status === 502 || r.status === 504) return "servicio caído (el proxy no lo alcanza)";
  return (r.data && r.data.error) || `error HTTP ${r.status}`;
}

const msgTimers = {};
function setMsg(id, text, kind) {
  const el = $(id);
  el.textContent = text || "";
  el.className = "msg" + (kind ? " " + kind : "");
  clearTimeout(msgTimers[id]);
  // Las confirmaciones se borran solas para no quedar desactualizadas;
  // los errores se quedan hasta la siguiente acción.
  if (kind === "ok") msgTimers[id] = setTimeout(() => setMsg(id, ""), 6000);
}

function setBadge(id, text, kind) {
  const el = $(id);
  el.textContent = text;
  el.className = "badge" + (kind ? " " + kind : "");
}

function setPauseButton(paused) {
  const b = $("b-pausa");
  b.textContent = paused ? "Reanudar consumo" : "Pausar consumo";
  b.className = paused ? "resume" : "";
}

function setPill(id, ok, title) {
  const el = $(id);
  el.className = "pill " + (ok ? "ok" : "bad");
  if (title) el.title = title;
}

function intValue(id) {
  const v = $(id).value.trim();
  return /^-?\d+$/.test(v) ? Number(v) : NaN;
}

// ---------- registro de eventos ----------

const MAX_LOG = 80;
let registro = load(sessionStorage, "poc-registro", []);

function logEvent(text, kind = "accion") {
  registro.push({ t: Date.now(), text, kind });
  if (registro.length > MAX_LOG) registro = registro.slice(-MAX_LOG);
  save(sessionStorage, "poc-registro", registro);
  renderRegistro();
  drawCharts();
}

function renderRegistro() {
  const ol = $("registro");
  ol.replaceChildren();
  for (const e of [...registro].reverse()) {
    const li = document.createElement("li");
    const dot = document.createElement("span");
    dot.className = "dot " + e.kind;
    const t = document.createElement("time");
    t.dateTime = new Date(e.t).toISOString();
    t.textContent = hora(e.t);
    const text = document.createElement("span");
    text.textContent = e.text;
    li.append(dot, t, text);
    ol.append(li);
  }
  $("registro-vacio").hidden = registro.length > 0;
}

$("b-borrar-log").addEventListener("click", () => {
  registro = [];
  save(sessionStorage, "poc-registro", registro);
  renderRegistro();
  drawCharts();
});

// Anota un cambio de estado solo si ya se conocía el anterior (no al cargar).
function transition(key, value, onChange) {
  const prev = seen[key];
  seen[key] = value;
  if (prev !== null && prev !== value) onChange(prev, value);
}

// ---------- cola ----------

async function pollCola() {
  const r = await api("GET", "/api/cola", undefined, 2500);
  const now = Date.now();
  if (!r.ok) {
    setPill("st-productor", false, errorText(r));
    transition("productor", false, () => logEvent("el productor no responde", "bad"));
    $("cola-nota").textContent = "No se pudo leer la cola: " + errorText(r);
    $("cola-nota").className = "note bad";
    samples.push({ t: now, pending: null, ackPending: null, pubRate: null, confRate: null, qRedel: null,
                   ...metRates, latP50: latNow.p50, latP95: latNow.p95 });
    prevCola = null;
    lastQueue = null;
  } else {
    const q = r.data;
    setPill("st-productor", true, "productor y NATS responden");
    transition("productor", true, () => logEvent("el productor responde", "ok"));
    let pubRate = null, confRate = null;
    if (prevCola) {
      const dt = (q.ts_ns - prevCola.ts_ns) / 1e9;
      if (dt > 0 && dt < GAP_MS / 1000) {
        pubRate = Math.max(0, (q.last_seq - prevCola.last_seq) / dt);
        confRate = Math.max(0, (q.confirmados - prevCola.confirmados) / dt);
      }
    }
    prevCola = q;
    lastQueue = q;
    samples.push({ t: now, pending: q.num_pending, ackPending: q.num_ack_pending, pubRate, confRate,
                   qRedel: q.num_redelivered, ...metRates, latP50: latNow.p50, latP95: latNow.p95 });
    $("cola-total").textContent = num(q.num_pending + q.num_ack_pending);
    $("cola-pend").textContent = num(q.num_pending);
    $("cola-ack").textContent = num(q.num_ack_pending);
    $("cola-conf").textContent = num(q.confirmados);
    $("cola-redel").textContent = num(q.num_redelivered);
    $("cola-seq").textContent = num(q.last_seq);
    const nota = $("cola-nota");
    nota.className = "note";
    nota.textContent = q.consumer_existe ? "" : "El consumidor durable pg-writer aún no existe (se crea al arrancar el consumidor).";
    if (q.consumer_existe) renderDurable(q);
  }
  while (samples.length && samples[0].t < now - WINDOW_MS) samples.shift();
  const last = samples[samples.length - 1];
  $("kpi-pub").textContent = last.pubRate === null ? "–" : num(Math.round(last.pubRate));
  $("kpi-conf").textContent = last.confRate === null ? "–" : num(Math.round(last.confRate));
  const peak = samples.reduce((m, s) => (s.pending === null ? m : Math.max(m, s.pending + s.ackPending)), 0);
  $("cola-peak").textContent = num(peak);
  drawCharts();
}

// ---------- durable pg-writer (ack_wait, max_deliver) ----------

const maxDeliverText = (n) => (n === -1 ? "sin límite" : num(n));

function renderDurable(q) {
  if (!durableFormInit) {
    // Los valores viven en JetStream: se toman de ahí al cargar.
    $("d-ackwait").value = q.ack_wait_s;
    $("d-maxdel").value = q.max_deliver;
    durableFormInit = true;
  }
  $("d-actual").textContent = `En JetStream ahora: ack_wait ${num(q.ack_wait_s)} s, max_deliver ${maxDeliverText(q.max_deliver)}.`;
  const valor = `${q.ack_wait_s}/${q.max_deliver}`;
  transition("durable", valor, () => logEvent(`durable: ack_wait ${num(q.ack_wait_s)} s, max_deliver ${maxDeliverText(q.max_deliver)}`, "accion"));
}

async function durable(body) {
  actionSeq++;
  const r = await api("POST", "/api/cola/config", body);
  if (!r.ok) {
    setMsg("c-msg", errorText(r), "bad");
    return false;
  }
  $("d-ackwait").value = r.data.ack_wait_s;
  $("d-maxdel").value = r.data.max_deliver;
  setMsg("c-msg", `Durable actualizado: ack_wait ${num(r.data.ack_wait_s)} s, max_deliver ${maxDeliverText(r.data.max_deliver)}.`, "ok");
  // El cambio lo anota renderDurable al leerlo de JetStream en el próximo sondeo.
  return true;
}

$("f-durable").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const ack_wait_s = intValue("d-ackwait"), max_deliver = intValue("d-maxdel");
  if (Number.isNaN(ack_wait_s)) return setMsg("c-msg", "ack_wait debe ser un número entero de segundos", "bad");
  if (Number.isNaN(max_deliver)) return setMsg("c-msg", "max_deliver debe ser un número entero (-1 = sin límite)", "bad");
  durable({ ack_wait_s, max_deliver });
});

// ---------- NATS (natsvisor) ----------

async function pollNats() {
  const r = await api("GET", "/api/nats", undefined, 2500);
  if (!r.ok) {
    if (r.status === 501) { // el productor corre sin NATS_CONTROL_URL
      setPill("st-nats", true, "sin control de natsvisor");
      $("b-nats").disabled = true;
      return;
    }
    setPill("st-nats", false, `natsvisor: ${errorText(r)}`);
    return;
  }
  const n = r.data;
  $("b-nats").disabled = false;
  const arriba = n.pid > 0 && !n.reiniciando;
  let title = arriba ? `nats-server en marcha (pid ${n.pid}, arranque ${n.arranques})` : "nats-server detenido (reinicio en curso)";
  if (!arriba && n.caida_hasta_ns) {
    const s = Math.max(0, Math.ceil((n.caida_hasta_ns / 1e6 - Date.now()) / 1000));
    title += `, vuelve en ~${s} s`;
  }
  setPill("st-nats", arriba, title);
  transition("nats", arriba, (_, ok) => logEvent(ok ? "nats-server volvió a arrancar" : "nats-server detenido", ok ? "ok" : "bad"));
}

$("f-nats").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const caida_s = intValue("n-caida");
  if (Number.isNaN(caida_s)) return setMsg("x-msg", "la caída debe ser un número entero de segundos", "bad");
  await reiniciarNats($("n-modo").value, caida_s);
});

async function reiniciarNats(modo, caida_s) {
  const r = await api("POST", "/api/nats/reiniciar", { modo, caida_s });
  if (!r.ok) {
    setMsg("x-msg", errorText(r), "bad");
    return false;
  }
  setMsg("x-msg", `Reiniciando NATS (${modo}, caída ${num(caida_s)} s).`, "ok");
  logEvent(`reinicio de NATS: ${modo}, caída ${num(caida_s)} s`, "warn");
  seen.nats = false; // la caída ya quedó anotada
  pollNats();
  return true;
}

// ---------- gráficos (canvas) ----------

const CHARTS = {
  "ch-cola": {
    series: [
      { key: "pending", label: "pendientes", color: "--s1" },
      { key: "ackPending", label: "sin ack", color: "--s2" },
    ],
    value: num,
    tick: fmtTick,
    integer: true,
  },
  "ch-ritmo": {
    series: [
      { key: "pubRate", label: "publicados/s", color: "--s1" },
      { key: "confRate", label: "confirmados/s", color: "--s3" },
      { key: "insertRate", label: "insertados/s", color: "--s2" },
    ],
    value: (v) => num(Math.round(v)),
    tick: fmtTick,
    integer: true,
  },
  "ch-lat": {
    series: [
      { key: "latP50", label: "p50", color: "--s1" },
      { key: "latP95", label: "p95", color: "--s2" },
    ],
    value: ms,
    tick: msTick,
  },
  "ch-reentregas": {
    series: [
      { key: "redelRate", label: "reentregas/s", color: "--s2" },
      { key: "dupRate", label: "dup. PG/s", color: "--s1" },
      { key: "qRedel", label: "reentregados sin ack", color: "--s5" },
    ],
    value: (v) => fmtTick(v),
    tick: fmtTick,
  },
  "ch-errores": {
    series: [
      { key: "errRate", label: "errores/s", color: "--s4" },
      { key: "nakRate", label: "nak/s", color: "--s2" },
      { key: "termRate", label: "term/s", color: "--s5" },
      { key: "maxDelRate", label: "max_deliver/s", color: "--s1" },
    ],
    value: (v) => fmtTick(v),
    tick: fmtTick,
  },
  "ch-commits": {
    series: [
      { key: "ackRate", label: "ack/s", color: "--s3" },
      { key: "commitRate", label: "COMMITs lote/s", color: "--s1" },
    ],
    value: (v) => fmtTick(v),
    tick: fmtTick,
  },
};
const KIND_COLOR = { accion: "--accent", ok: "--ok", warn: "--warn", bad: "--bad" };
const hover = {}; // id del canvas -> x del cursor en px

function css(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

function niceMax(v) {
  if (v <= 0) return 10;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  // Máximos cuyas cuartas partes son redondas (5 marcas: 0, ¼, ½, ¾, máx.).
  for (const m of [1, 1.2, 2, 4, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

function geometry(canvas) {
  const w = canvas.clientWidth, h = canvas.clientHeight;
  const left = 56, right = 8, top = 10, bottom = 20;
  const tMax = Date.now(), tMin = tMax - WINDOW_MS;
  const pw = w - left - right, ph = h - top - bottom;
  return { w, h, left, top, pw, ph, tMin, tMax, x: (t) => left + (pw * (t - tMin)) / WINDOW_MS };
}

function nearestSample(t) {
  let best = null;
  for (const s of samples) if (!best || Math.abs(s.t - t) < Math.abs(best.t - t)) best = s;
  return best && Math.abs(best.t - t) <= GAP_MS ? best : null;
}

function drawChart(id) {
  const canvas = $(id);
  const cfg = CHARTS[id];
  const tip = canvas.parentElement.querySelector(".tip");
  const dpr = window.devicePixelRatio || 1;
  const g = geometry(canvas);
  if (g.w === 0) return;
  if (canvas.width !== Math.round(g.w * dpr) || canvas.height !== Math.round(g.h * dpr)) {
    canvas.width = Math.round(g.w * dpr);
    canvas.height = Math.round(g.h * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, g.w, g.h);

  let maxV = 0;
  for (const s of samples) {
    for (const ser of cfg.series) {
      const v = s[ser.key];
      if (v !== null && v !== undefined && v > maxV) maxV = v;
    }
  }
  let yMax = niceMax(maxV * 1.05); // un poco de aire sobre el máximo
  // Conteos: cuartos enteros (0, 1, 2, 3, 4 en vez de 0, 0,3, 0,6…).
  if (cfg.integer && yMax % 4 !== 0) yMax = Math.max(4, Math.ceil(yMax / 4) * 4);
  const y = (v) => g.top + g.ph - (g.ph * v) / yMax;

  // Rejilla y ejes.
  ctx.font = "11px system-ui, sans-serif";
  ctx.fillStyle = css("--muted");
  ctx.strokeStyle = css("--grid");
  ctx.lineWidth = 1;
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i++) {
    const yy = g.top + g.ph - (g.ph * i) / 4;
    ctx.beginPath();
    ctx.moveTo(g.left, Math.round(yy) + 0.5);
    ctx.lineTo(g.left + g.pw, Math.round(yy) + 0.5);
    ctx.stroke();
    ctx.fillText(cfg.tick((yMax * i) / 4), g.left - 6, yy);
  }
  ctx.textBaseline = "top";
  const labels = [[0, "−3 min", "left"], [60_000, "−2 min", "center"], [120_000, "−1 min", "center"], [WINDOW_MS, "ahora", "right"]];
  for (const [dt, text, align] of labels) {
    ctx.textAlign = align;
    ctx.fillText(text, g.x(g.tMin + dt), g.top + g.ph + 5);
  }

  // Marcas del registro: línea punteada y un triángulo arriba.
  for (const e of registro) {
    if (e.t < g.tMin || e.t > g.tMax) continue;
    const xx = Math.round(g.x(e.t)) + 0.5;
    ctx.strokeStyle = ctx.fillStyle = css(KIND_COLOR[e.kind] || "--accent");
    ctx.globalAlpha = 0.5;
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(xx, g.top);
    ctx.lineTo(xx, g.top + g.ph);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.globalAlpha = 1;
    ctx.beginPath();
    ctx.moveTo(xx - 4, g.top - 7);
    ctx.lineTo(xx + 4, g.top - 7);
    ctx.lineTo(xx, g.top - 1);
    ctx.closePath();
    ctx.fill();
  }

  // Series: se cortan donde falta el dato o hay un hueco de tiempo.
  for (const ser of cfg.series) {
    ctx.strokeStyle = css(ser.color);
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.beginPath();
    let prevT = null;
    for (const s of samples) {
      const v = s[ser.key];
      if (v === null || v === undefined) { prevT = null; continue; }
      if (prevT !== null && s.t - prevT <= GAP_MS) ctx.lineTo(g.x(s.t), y(v));
      else ctx.moveTo(g.x(s.t), y(v));
      prevT = s.t;
    }
    ctx.stroke();
  }

  // Cursor y tooltip.
  const hx = hover[id];
  const sample = hx === undefined ? null : nearestSample(g.tMin + ((hx - g.left) / g.pw) * WINDOW_MS);
  if (!sample) {
    tip.hidden = true;
    return;
  }
  const sx = Math.round(g.x(sample.t)) + 0.5;
  ctx.strokeStyle = css("--faint");
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(sx, g.top);
  ctx.lineTo(sx, g.top + g.ph);
  ctx.stroke();
  for (const ser of cfg.series) {
    const v = sample[ser.key];
    if (v === null || v === undefined) continue;
    ctx.fillStyle = css(ser.color);
    ctx.beginPath();
    ctx.arc(sx, y(v), 3.5, 0, 2 * Math.PI);
    ctx.fill();
  }
  renderTip(tip, cfg, sample, sx, g.w);
}

function renderTip(tip, cfg, sample, sx, width) {
  tip.replaceChildren();
  const t = document.createElement("div");
  t.className = "t";
  t.textContent = hora(sample.t);
  tip.append(t);
  for (const ser of cfg.series) {
    const row = document.createElement("div");
    row.className = "row";
    const label = document.createElement("span");
    const sw = document.createElement("i");
    sw.className = "sw " + ser.color.slice(2);
    label.append(sw, ser.label);
    const val = document.createElement("b");
    const v = sample[ser.key];
    val.textContent = v === null || v === undefined ? "–" : cfg.value(v);
    row.append(label, val);
    tip.append(row);
  }
  for (const e of registro) {
    if (Math.abs(e.t - sample.t) > 1500) continue;
    const ev = document.createElement("div");
    ev.className = "ev";
    ev.textContent = e.text;
    tip.append(ev);
  }
  tip.hidden = false;
  // A la derecha del cursor, o a la izquierda si no cabe.
  const tw = tip.offsetWidth;
  tip.style.left = `${sx + 12 + tw > width ? Math.max(0, sx - 12 - tw) : sx + 12}px`;
}

function drawCharts() {
  for (const id of Object.keys(CHARTS)) drawChart(id);
}

for (const id of Object.keys(CHARTS)) {
  const canvas = $(id);
  canvas.addEventListener("mousemove", (ev) => {
    hover[id] = ev.offsetX;
    drawChart(id);
  });
  canvas.addEventListener("mouseleave", () => {
    delete hover[id];
    drawChart(id);
  });
}

// ---------- consumidor ----------

function consumoText(c) {
  if (c.pausado) return "pausado";
  const parts = [c.velocidad > 0 ? `${num(c.velocidad)} msg/s` : "sin límite", `lote ${num(c.lote)}`];
  if (!c.commit_lote) parts.push("COMMIT por msg");
  return parts.join(", ");
}

async function pollConsumidor() {
  const seq = actionSeq;
  const [r, m, x] = await Promise.all([
    api("GET", "/api/consumidor", undefined, 3500),
    api("GET", "/api/metricas", undefined, 3500),
    api("GET", "/api/rechazados", undefined, 3500),
  ]);
  // Una acción posterior ya pidió su propio sondeo: esta respuesta puede ser
  // anterior a la acción y anotaría cambios falsos.
  if (seq !== actionSeq) return;
  if (!r.ok) {
    setPill("st-consumidor", false, errorText(r));
    setPill("st-pg", false, "desconocido: el consumidor no responde");
    setBadge("c-estado", "consumidor caído", "bad");
    transition("consumidor", false, () => logEvent("el consumidor no responde", "bad"));
  } else {
    const c = r.data;
    setPill("st-consumidor", true, "el consumidor responde");
    transition("consumidor", true, () => logEvent("el consumidor responde", "ok"));
    setPill("st-pg", c.conectado_pg, c.conectado_pg ? "PostgreSQL responde" : "PostgreSQL no responde");
    transition("pg", c.conectado_pg, (_, ok) => logEvent(ok ? "PostgreSQL disponible" : "PostgreSQL no responde", ok ? "ok" : "bad"));
    $("c-filas").textContent = num(c.total_filas);
    renderRows(c.filas || []);
  }
  if (!m.ok) {
    $("kpi-e2e").textContent = "–";
    latNow = { p50: null, p95: null };
    prevMet = null;
    metRates = emptyRates();
  } else {
    const d = m.data;
    const nowMet = Date.now();
    if (prevMet && prevMet.inicio_ns === d.inicio_ns) {
      const dt = (nowMet - prevMet.t) / 1000;
      if (dt > 0 && dt < 10) {
        const rate = (cur, prev) => Math.max(0, (cur - prev) / dt);
        metRates = {
          insertRate: rate(d.inserted, prevMet.inserted),
          redelRate: rate(d.redelivered, prevMet.redelivered),
          dupRate: rate(d.duplicates_absorbed, prevMet.duplicates_absorbed),
          errRate: rate(d.errors, prevMet.errors),
          nakRate: rate(d.naked, prevMet.naked),
          termRate: rate(d.termed, prevMet.termed),
          maxDelRate: rate(d.max_deliveries || 0, prevMet.max_deliveries || 0),
          ackRate: rate(d.acked || 0, prevMet.acked || 0),
          commitRate: rate(d.batch_commits, prevMet.batch_commits),
        };
      }
    } else if (prevMet && prevMet.inicio_ns !== d.inicio_ns) {
      metRates = emptyRates();
    }
    prevMet = {
      t: nowMet, inicio_ns: d.inicio_ns, inserted: d.inserted, redelivered: d.redelivered,
      duplicates_absorbed: d.duplicates_absorbed, errors: d.errors, naked: d.naked,
      termed: d.termed, max_deliveries: d.max_deliveries || 0, acked: d.acked || 0,
      batch_commits: d.batch_commits,
    };
    consumerPaused = d.pausado;
    setPauseButton(d.pausado);
    const b = d.bucle || { ok: true, latido_hace_s: null };
    if (r.ok) {
      if (!b.ok) setBadge("c-estado", `bucle colgado: sin latido hace ${num(Math.round(b.latido_hace_s))} s`, "bad");
      else setBadge("c-estado", consumoText(d), d.pausado ? "warn" : "ok");
    }
    $("m-bucle").textContent = b.latido_hace_s === null ? "–"
      : b.ok ? `da vueltas (latido hace ${b.latido_hace_s.toFixed(1)} s)`
      : `colgado: sin latido hace ${num(Math.round(b.latido_hace_s))} s (/healthz da 503)`;
    $("m-bucle").className = b.ok ? "" : "bad-text";
    transition("bucle", b.ok, (_, ok) => logEvent(ok
      ? "el bucle de consumo volvió a dar vueltas"
      : `el bucle de consumo está colgado: la API responde pero no procesa (sin latido hace ${num(Math.round(b.latido_hace_s))} s)`,
    ok ? "ok" : "bad"));
    if (!consumoFormInit) {
      // Los controles de consumo viven en el consumidor: se toman de él al cargar.
      $("c-vel").value = d.velocidad;
      $("c-lote").value = d.lote;
      $("c-commit").checked = d.commit_lote;
      consumoFormInit = true;
    }
    transition("inicio", d.inicio_ns, () => logEvent("el consumidor se reinició (contadores en cero)", "warn"));
    $("m-inst").textContent = d.instancia ? `(${d.instancia})` : "";
    $("m-ins").textContent = num(d.inserted);
    $("m-dup").textContent = num(d.duplicates_absorbed);
    $("m-redel").textContent = num(d.redelivered);
    $("m-err").textContent = `${num(d.naked)} / ${num(d.termed)} / ${num(d.errors)}`;
    $("m-commits").textContent = num(d.batch_commits);
    $("m-lat").textContent = d.muestras ? `${ms(d.p50)} / ${ms(d.p95)} / ${ms(d.p99)}` : "–";
    $("kpi-e2e").textContent = d.muestras ? ms(d.p95) : "–";
    const w = d.ventana_5s || {};
    latNow = w.muestras ? { p50: w.p50, p95: w.p95 } : { p50: null, p95: null };
    const f = d.fallas || {};
    const activa = f.modo && f.modo !== "ninguno";
    if (activa) setBadge("x-activa", `${f.modo}: quedan ${num(f.restantes)}${f.unidad === "s" ? " s" : ""}`, "warn");
    else setBadge("x-activa", "ninguna");
    transition("falla", activa ? f.modo : "", (prev, now) => {
      if (prev && !now) logEvent(`la falla ${prev} se agotó`, "ok");
    });
  }
  if (x.ok) {
    const tot = x.data.total;
    $("m-rej").textContent = `${num(tot.term)} / ${num(tot.max_deliver)}`;
    const n = tot.term + tot.max_deliver;
    const count = $("rech-total");
    count.textContent = num(n);
    count.className = "count" + (n ? " bad" : "");
    transition("rech", n, (prev, now) => {
      if (now > prev) logEvent(`${num(now - prev)} mensaje(s) rechazado(s): ver la pestaña Rechazados`, "bad");
    });
    renderRejected(x.data.ultimos || []);
  }
}

function emptyRow(tbody, text, cols = 5) {
  const td = tbody.insertRow().insertCell();
  td.colSpan = cols;
  td.className = "empty";
  td.textContent = text;
}

function timeMs(iso) {
  const d = new Date(iso);
  return hora(d) + "." + String(d.getMilliseconds()).padStart(3, "0");
}

function renderRows(rows) {
  const tbody = $("t-filas");
  tbody.replaceChildren();
  if (!rows.length) return emptyRow(tbody, "sin filas", 6);
  for (const f of rows) {
    const tr = tbody.insertRow();
    tr.insertCell().textContent = num(f.stream_seq);
    tr.insertCell().textContent = f.tipo;
    tr.insertCell().textContent = f.cliente;
    const monto = tr.insertCell();
    monto.className = "num";
    monto.textContent = f.monto === null ? "–" : f.monto.toFixed(2);
    const b = tr.insertCell();
    b.className = "num";
    b.textContent = f.bytes ? num(f.bytes) : "–";
    b.title = f.con_datos ? "con datos propios" : "";
    tr.insertCell().textContent = timeMs(f.insertado_en);
  }
}

function renderRejected(rows) {
  const tbody = $("t-rech");
  tbody.replaceChildren();
  if (!rows.length) return emptyRow(tbody, "sin rechazos");
  for (const f of rows) {
    const tr = tbody.insertRow();
    tr.title = f.payload === null ? "(el mensaje original ya no está en el stream)" : f.payload;
    tr.insertCell().textContent = num(f.stream_seq);
    const origen = tr.insertCell();
    const b = document.createElement("span");
    b.className = "badge " + (f.origen === "term" ? "bad" : "warn");
    b.textContent = f.origen;
    origen.append(b);
    const motivo = tr.insertCell();
    motivo.className = "motivo";
    motivo.textContent = f.motivo;
    const entregas = tr.insertCell();
    entregas.className = "num";
    entregas.textContent = num(f.entregas);
    tr.insertCell().textContent = timeMs(f.rechazado_en);
  }
}

// ---------- pruebas y verificación ----------

function renderSummary(s) {
  const done = s.publicados + s.fallidos;
  $("p-barra").style.width = `${Math.min(100, (100 * done) / Math.max(1, s.solicitados))}%`;
  $("p-resumen").hidden = false;
  $("p-vacio").hidden = true;
  $("r-estado").textContent = s.estado;
  $("r-pub").textContent = `${num(s.publicados)} de ${num(s.solicitados)}`;
  $("r-dupe").textContent = num(s.duplicados_enviados);
  $("r-dupd").textContent = num(s.duplicados_descartados);
  $("r-fall").textContent = num(s.fallidos);
  $("r-raf").textContent = s.rafagas ? num(s.rafagas) : "–";
  $("r-sinack").textContent = s.sin_puback ? `${num(s.sin_puback)} / ${num(s.reenvios_descartados)}` : "–";
  $("r-tasa").textContent = `${num(Math.round(s.tasa_real))} ev/s` +
    (s.tasa_maxima ? ` (tope de caudal: ${num(s.tasa_maxima)})` : "");
  $("r-tam").textContent = s.publicados ? bytesText(s.tamano_medio) : "–";
  const mbs = s.tasa_real * (s.tamano_medio || 0);
  $("r-vol").textContent = s.publicados ? `${bytesText(s.bytes_publicados)} (${bytesText(mbs)}/s)` : "–";
  const l = s.lat_ack_ms || {};
  $("r-lat").textContent = `${ms(l.p50)} / ${ms(l.p95)} / ${ms(l.p99)} / ${ms(l.max)}`;
}

async function pollPrueba() {
  // La prueba en curso, o una vez al cargar la última recordada.
  const id = currentTest || (lastSummary ? null : lastTest);
  if (!id) return;
  const r = await api("GET", `/api/prueba/${encodeURIComponent(id)}`, undefined, 2500);
  if (!r.ok) {
    if (r.status === 404) {
      // El productor se reinició y ya no conoce la prueba.
      if (currentTest) {
        setMsg("p-msg", "El productor se reinició: la prueba en curso se perdió.", "bad");
        logEvent("el productor ya no conoce la prueba en curso (¿se reinició?)", "bad");
      }
      if (id === lastTest) {
        lastTest = null;
        save(localStorage, "poc-ultima-prueba", null);
      }
      currentTest = null;
      $("b-lanzar").disabled = false;
      return;
    }
    if (currentTest) setMsg("p-msg", errorText(r), "bad");
    return;
  }
  const s = r.data;
  lastSummary = s;
  renderSummary(s);
  if (s.estado === "corriendo") {
    currentTest = s.id;
    tracked.add(s.id);
    $("b-lanzar").disabled = true;
  } else if (currentTest) {
    setMsg("p-msg", `Prueba ${s.estado}.`, s.fallidos ? "bad" : "ok");
    logEvent(`prueba ${s.estado}: ${num(s.publicados)} publicados a ${num(Math.round(s.tasa_real))} ev/s`,
             s.fallidos ? "bad" : "accion");
    currentTest = null;
    $("b-lanzar").disabled = false;
  }
}

// Compara lo publicado por la última prueba con lo que hay en PostgreSQL
// (filas + rechazos con su prueba_id).
async function pollVerificacion() {
  const s = lastSummary;
  if (!s || (verif.id === s.id && verif.done)) return;
  if (verif.id !== s.id) verif = { id: s.id, done: false, bad: 0 };
  // Primero solo conteos: la latencia ordena todas las filas de la prueba y se
  // pide una vez, cuando la prueba está completa (no cada 2 s durante el envío).
  const url = `/api/verificacion/${encodeURIComponent(s.id)}`;
  let r = await api("GET", url + "?latencia=0", undefined, 30000);
  if (!r.ok) {
    setBadge("r-verif", `sin datos: ${errorText(r)}`, "");
    return;
  }
  let v = r.data;
  const running = s.estado === "corriendo";
  const total = (x) => x.en_pg + x.rechazados.term + x.rechazados.max_deliver;
  if (!running && total(v) >= s.publicados) {
    r = await api("GET", url, undefined, 30000);
    if (r.ok) v = r.data;
  }
  const rech = v.rechazados.term + v.rechazados.max_deliver;
  const got = v.en_pg + rech;
  const faltan = Math.max(0, s.publicados - got);
  const busy = !lastQueue || lastQueue.num_pending + lastQueue.num_ack_pending > 0;
  const l = v.lat_e2e_ms;
  $("r-e2e").textContent = l ? `${ms(l.p50)} / ${ms(l.p95)} / ${ms(l.p99)}` : "–";

  if (!running && faltan === 0) {
    // De más: publicados cuyo PubAck falló pero llegaron, o un mensaje ya
    // guardado que además agotó max_deliver (COMMIT hecho, respuesta perdida).
    const extra = got > s.publicados ? ` (${num(got - s.publicados)} de más: PubAck fallido o rechazo de uno ya guardado)` : "";
    const text = `completa: ${num(v.en_pg)} mensajes en PostgreSQL${rech ? ` + ${num(rech)} rechazados` : ""} - 0 perdidos${extra}`;
    setBadge("r-verif", text, rech ? "warn" : "ok");
    verif.done = true;
    if (tracked.has(s.id)) logEvent(`verificación ${text}`, rech ? "warn" : "ok");
  } else if (running || busy) {
    verif.bad = 0;
    setBadge("r-verif", `en tránsito: ${num(got)} de ${num(s.publicados)}`, "");
  } else if (++verif.bad >= 3) {
    // Cola vacía y aún faltan: tres lecturas seguidas para descartar un instante de carrera.
    setBadge("r-verif", `faltan ${num(faltan)} con la cola vacía`, "bad");
    if (verif.bad === 3 && tracked.has(s.id)) logEvent(`verificación: faltan ${num(faltan)} eventos en PostgreSQL`, "bad");
  }
}

async function lanzar(body) {
  $("b-lanzar").disabled = true;
  const r = await api("POST", "/api/prueba", body);
  if (r.status !== 201) {
    $("b-lanzar").disabled = !!currentTest;
    setMsg("p-msg", errorText(r), "bad");
    return false;
  }
  currentTest = lastTest = r.data.id;
  tracked.add(lastTest);
  save(localStorage, "poc-ultima-prueba", lastTest);
  lastSummary = null;
  verif = { id: null, done: false, bad: 0 };
  setBadge("r-verif", "en tránsito", "");
  $("r-e2e").textContent = "–";
  $("p-barra").style.width = "0";
  setMsg("p-msg", "Prueba en curso…");
  const rafagas = body.rafaga_eventos > 0 && body.rafaga_cada_s > 0;
  let text = `prueba lanzada: ${num(body.eventos)} eventos ${body.tasa ? `a ${num(body.tasa)}/s` : rafagas ? "solo en ráfagas" : "sin pausa"}`;
  if (rafagas) text += `, ráfagas de ${num(body.rafaga_eventos)} cada ${num(body.rafaga_cada_s)} s`;
  if (body.duplicar_cada) text += `, duplicar cada ${body.duplicar_cada}${body.duplicar_sin_msgid ? " sin Msg-Id" : ""}`;
  if (body.sin_puback_cada) text += `, perder el PubAck cada ${body.sin_puback_cada}${body.duplicar_sin_msgid ? " (reenvío sin Msg-Id)" : ""}`;
  const carga = describeCarga(body);
  if (carga) text += ` (${carga})`;
  logEvent(text);
  pollPrueba();
  return true;
}

$("f-prueba").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const body = {
    eventos: intValue("p-eventos"),
    tasa: intValue("p-tasa"),
    duplicar_cada: intValue("p-dup"),
    duplicar_sin_msgid: $("p-sinid").checked,
    sin_puback_cada: intValue("p-sinack"),
    rafaga_eventos: intValue("p-raf-ev"),
    rafaga_cada_s: intValue("p-raf-cada"),
  };
  for (const [k, v] of Object.entries(body)) {
    if (Number.isNaN(v)) return setMsg("p-msg", `${k} debe ser un número entero`, "bad");
  }
  const carga = cargaForm();
  if (carga.error) return setMsg("p-msg", carga.error, "bad");
  lanzar({ ...body, ...carga.body });
});

// ---------- carga personalizada ----------

const STREAM_MAX_BYTES = 256 * 1024 * 1024; // MaxBytes del stream EVENTS
const EVENTO_MINIMO = 190;                  // bytes de un evento sin datos ni relleno
const CAUDAL_MAX = 4 * 1024 * 1024;         // CAUDAL_MAX_MIB del productor (por defecto)

function bytesText(n) {
  if (n === null || n === undefined) return "–";
  if (n < 1024) return `${num(Math.round(n))} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(n < 10240 ? 1 : 0)} KiB`;
  return `${(n / 1024 / 1024).toFixed(1)} MiB`;
}

// Lee tamaño y datos del formulario: {body} con los campos a enviar, o {error}.
// Tamaño en bytes según la unidad elegida (B, KiB o MiB); acepta decimales.
function tamanoBytes() {
  const v = $("p-tamano").value.trim().replace(",", ".");
  if (!/^\d+(\.\d+)?$/.test(v)) return NaN;
  return Math.round(Number(v) * Number($("p-tamano-unidad").value));
}

// Ajusta step/max del campo a la unidad elegida.
function syncTamanoUnidad() {
  const mult = Number($("p-tamano-unidad").value);
  $("p-tamano").step = mult === 1 ? "1" : "any";
  $("p-tamano").max = String(16384 / mult);
}

function cargaForm() {
  const tamano = tamanoBytes();
  const texto = $("p-datos").value.trim();
  $("p-datos").classList.remove("invalid");
  $("p-tamano").classList.remove("invalid");
  if (Number.isNaN(tamano) || tamano < 0 || tamano > 16384) {
    $("p-tamano").classList.add("invalid");
    return { error: "El tamaño del evento debe estar entre 0 y 16 384 bytes (16 KiB, 0,015625 MiB)." };
  }
  const body = {};
  if (tamano > 0) body.tamano_bytes = tamano;
  if (texto) {
    let datos;
    try { datos = JSON.parse(texto); } catch (e) {
      $("p-datos").classList.add("invalid");
      return { error: `Datos propios: JSON inválido (${e.message}).` };
    }
    if (datos === null || typeof datos !== "object" || Array.isArray(datos)) {
      $("p-datos").classList.add("invalid");
      return { error: "Datos propios: debe ser un objeto JSON, p. ej. {\"origen\": \"erp\"}." };
    }
    body.datos = datos;
  }
  return { body };
}

function tamanoEstimado(body) {
  const datos = body.datos ? new TextEncoder().encode(JSON.stringify(body.datos)).length + 9 : 0;
  return Math.max(body.tamano_bytes || 0, EVENTO_MINIMO + datos);
}

function describeCarga(body) {
  const parts = [];
  if (body.tamano_bytes) parts.push(`${bytesText(body.tamano_bytes)}/evento`);
  if (body.datos) parts.push("datos propios");
  return parts.join(" + ");
}

function updateCarga() {
  const c = cargaForm();
  const resumen = $("p-carga-resumen");
  const cap = $("p-capacidad");
  if (c.error) {
    setBadge("p-carga-resumen", "inválida", "bad");
    cap.textContent = "";
    return;
  }
  const d = describeCarga(c.body);
  setBadge("p-carga-resumen", d || "mínima", d ? "warn" : "");
  const eventos = intValue("p-eventos");
  const tam = tamanoEstimado(c.body);
  const total = Number.isNaN(eventos) ? 0 : eventos * tam;
  cap.className = "hint" + (total > STREAM_MAX_BYTES ? " warn" : "");
  const tope = Math.floor(CAUDAL_MAX / tam);
  const topeTxt = tope < 10000 ? ` Con el tope de caudal (4 MiB/s), hasta ${num(tope)} ev/s.` : "";
  cap.textContent = `~${bytesText(tam)} por evento, ${bytesText(total)} en total.${topeTxt} ` +
    (total > STREAM_MAX_BYTES
      ? "Supera los 256 MiB del stream: si el consumo se atrasa, JetStream descarta los mensajes más viejos."
      : `El stream guarda unos ${num(Math.floor(STREAM_MAX_BYTES / tam))} eventos de este tamaño.`);
  resumen.title = cap.textContent;
}

for (const id of ["p-tamano", "p-datos", "p-eventos"]) $(id).addEventListener("input", updateCarga);

function updateRafagas() {
  const ev = intValue("p-raf-ev"), cada = intValue("p-raf-cada");
  if (ev > 0 && cada > 0) setBadge("p-rafagas-resumen", `${num(ev)} cada ${num(cada)} s`, "warn");
  else if ((ev > 0) !== (cada > 0)) setBadge("p-rafagas-resumen", "incompleta", "bad");
  else setBadge("p-rafagas-resumen", "no");
}
for (const id of ["p-raf-ev", "p-raf-cada"]) $(id).addEventListener("input", updateRafagas);
// Al cambiar de unidad se convierte el valor para conservar el mismo tamaño en bytes.
let tamanoMultPrev = Number($("p-tamano-unidad").value);
$("p-tamano-unidad").addEventListener("change", () => {
  const v = Number($("p-tamano").value.trim().replace(",", "."));
  const mult = Number($("p-tamano-unidad").value);
  if (Number.isFinite(v)) $("p-tamano").value = String(+(v * tamanoMultPrev / mult).toFixed(6));
  tamanoMultPrev = mult;
  syncTamanoUnidad();
  updateCarga();
});

$("b-detener").addEventListener("click", async () => {
  const r = await api("POST", "/api/prueba/detener", undefined, 10000);
  if (!r.ok) setMsg("p-msg", errorText(r), "bad");
  else if (currentTest) logEvent("prueba detenida a mano", "warn");
  pollPrueba();
});

// ---------- consumo y fallas ----------

function describeConsumo(body) {
  const parts = [];
  if (body.pausado === true) parts.push("consumo pausado");
  if (body.pausado === false) parts.push("consumo reanudado");
  if (body.velocidad !== undefined) parts.push(body.velocidad ? `velocidad ${num(body.velocidad)} msg/s` : "velocidad sin límite");
  if (body.lote !== undefined) parts.push(`lote ${body.lote}`);
  if (body.commit_lote !== undefined) parts.push(body.commit_lote ? "COMMIT por lote" : "COMMIT por mensaje");
  return parts.join(", ");
}

async function consumo(body) {
  actionSeq++;
  const r = await api("POST", "/api/consumo", body);
  if (!r.ok) {
    setMsg("c-msg", errorText(r), "bad");
    return false;
  }
  const c = r.data;
  consumerPaused = c.pausado;
  setPauseButton(c.pausado);
  setBadge("c-estado", consumoText(c), c.pausado ? "warn" : "ok");
  $("c-vel").value = c.velocidad;
  $("c-lote").value = c.lote;
  $("c-commit").checked = c.commit_lote;
  setMsg("c-msg", c.pausado ? "Consumo pausado." : `Consumiendo: ${consumoText(c)}.`, "ok");
  logEvent(describeConsumo(body), body.pausado === true ? "warn" : "accion");
  pollConsumidor();
  return true;
}

$("f-consumo").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const velocidad = intValue("c-vel"), lote = intValue("c-lote");
  if (Number.isNaN(velocidad)) return setMsg("c-msg", "velocidad debe ser un número entero", "bad");
  if (Number.isNaN(lote)) return setMsg("c-msg", "lote debe ser un número entero", "bad");
  consumo({ velocidad, lote, commit_lote: $("c-commit").checked });
});

$("b-pausa").addEventListener("click", () => consumo({ pausado: !consumerPaused }));

// Fallas que duran un tiempo (segundos) en vez de afectar a N mensajes.
const FALLAS_TIEMPO = {
  red_bd: "Los paquetes entre el consumidor y PostgreSQL se pierden (sin RST): las consultas se cuelgan hasta el timeout (5 s), el consumidor hace nak y deja de leer hasta que la red vuelva. La verificación va por otra conexión y sigue funcionando.",
  zombi: "El bucle de consumo toma un lote y se cuelga: la API responde, pero no procesa nada. La cola crece, lo tomado se reentrega al vencer ack_wait y, sin latido por 20 s, /healthz da 503.",
};

async function fallas(modo, cantidad, segundos) {
  actionSeq++;
  const body = modo in FALLAS_TIEMPO ? { modo, segundos } : { modo, cantidad };
  const r = await api("POST", "/api/fallas", body);
  if (!r.ok) {
    setMsg("x-msg", errorText(r), "bad");
    return false;
  }
  const quitadas = r.data.modo === "ninguno";
  const porTiempo = r.data.unidad === "s";
  setMsg("x-msg", quitadas ? "Fallas quitadas."
    : porTiempo ? `Falla ${r.data.modo} activa durante ${num(r.data.restantes)} s.`
    : `Falla ${r.data.modo} aplicada a los próximos ${num(r.data.restantes)} mensajes.`, "ok");
  logEvent(quitadas ? "fallas quitadas"
    : porTiempo ? `falla ${r.data.modo} durante ${num(r.data.restantes)} s`
    : `falla ${r.data.modo} × ${num(r.data.restantes)}`, quitadas ? "accion" : "warn");
  seen.falla = quitadas ? "" : r.data.modo; // este cambio ya quedó anotado
  pollConsumidor();
  return true;
}

function syncFallaForm() {
  const modo = $("x-modo").value;
  const porTiempo = modo in FALLAS_TIEMPO;
  $("x-cant-label").textContent = porTiempo ? "Duración (s)" : "Cantidad de mensajes";
  $("x-cant").min = porTiempo ? "1" : "0";
  $("x-cant").max = porTiempo ? "600" : "";
  $("x-hint").dataset.tip = FALLAS_TIEMPO[modo] || "";
  $("x-hint").hidden = !porTiempo;
}
$("x-modo").addEventListener("change", syncFallaForm);

$("f-fallas").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const n = intValue("x-cant");
  const modo = $("x-modo").value;
  if (Number.isNaN(n)) return setMsg("x-msg", modo in FALLAS_TIEMPO ? "la duración debe ser un número entero de segundos" : "cantidad debe ser un número entero", "bad");
  fallas(modo, n, n);
});

// ---------- escenarios del guion ----------

const prueba = (eventos, tasa = 0, duplicar_cada = 0, duplicar_sin_msgid = false,
                { sin_puback_cada = 0, rafaga_eventos = 0, rafaga_cada_s = 0 } = {}) =>
  ({ eventos, tasa, duplicar_cada, duplicar_sin_msgid, sin_puback_cada, rafaga_eventos, rafaga_cada_s });
const normal = { pausado: false, velocidad: 0 };
const esperar = (msWait) => () => new Promise((res) => setTimeout(() => res(true), msWait));

function fillPrueba(p) {
  $("p-eventos").value = p.eventos;
  $("p-tasa").value = p.tasa;
  $("p-dup").value = p.duplicar_cada;
  $("p-sinid").checked = p.duplicar_sin_msgid;
  $("p-sinack").value = p.sin_puback_cada;
  $("p-raf-ev").value = p.rafaga_eventos;
  $("p-raf-cada").value = p.rafaga_cada_s;
  if (p.rafaga_eventos) $("p-rafagas").open = true;
  saveForms();
  updateCarga();
  updateRafagas();
}

// max_deliver actual del durable (lo lee el sondeo de la cola).
function maxDeliverActual() {
  return lastQueue && lastQueue.consumer_existe ? lastQueue.max_deliver : 10;
}

async function agotarMaxDeliver() {
  const md = maxDeliverActual();
  if (md < 1) {
    setMsg("e-msg", "max_deliver está sin límite (-1): ningún mensaje lo agota. Ponlo en un número (p. ej. 10) en Consumo → Durable.", "bad");
    return false;
  }
  if (5 * md > 1000) {
    setMsg("e-msg", `Con max_deliver ${num(md)} el escenario tardaría demasiado (${num(5 * md)} fallas). Bájalo a 10–50 en Consumo → Durable.`, "bad");
    return false;
  }
  return fallas("db_error", 5 * md);
}

async function lanzarPaso(p) {
  fillPrueba(p);
  // Los escenarios respetan la carga personalizada del formulario.
  const carga = cargaForm();
  if (carga.error) {
    setMsg("p-msg", carga.error, "bad");
    return false;
  }
  return lanzar({ ...p, ...carga.body });
}

// Las fallas se aplican a los próximos mensajes: con mensajes viejos en la
// cola, serían ellos los afectados. Espera hasta 60 s a que se vacíe.
async function colaVacia() {
  const limite = Date.now() + 60_000;
  let ceros = 0;
  while (Date.now() < limite) {
    const r = await api("GET", "/api/cola", undefined, 2500);
    if (r.ok) {
      ceros = r.data.num_pending + r.data.num_ack_pending === 0 ? ceros + 1 : 0;
      if (ceros >= 2) {
        setMsg("e-msg", "");
        return true;
      }
      setMsg("e-msg", `Esperando a que la cola se vacíe (${num(r.data.num_pending + r.data.num_ack_pending)} mensajes)…`);
    }
    await new Promise((res) => setTimeout(res, 500));
  }
  setMsg("e-msg", "La cola no se vació en 60 s: pausa la prueba en curso o usa Restablecer.", "bad");
  return false;
}

const ESCENARIOS = [
  { n: "1", nombre: "La cola crece", desc: "Pausa el consumo y lanza 500 eventos a 100/s: la cola sube hasta 500.",
    pasos: [() => consumo({ pausado: true }), () => lanzarPaso(prueba(500, 100))] },
  { n: "2", nombre: "La cola baja", desc: "Limita el consumo a 50 msg/s y lo reanuda: la cola baja a ritmo constante.",
    pasos: [() => consumo({ velocidad: 50, pausado: false })] },
  { n: "3", nombre: "Sin ack", desc: "sin_ack × 5 y 50 eventos: a los 10 s (ack_wait) JetStream los reentrega y PostgreSQL absorbe el duplicado.",
    pasos: [() => consumo(normal), colaVacia, () => fallas("sin_ack", 5), () => lanzarPaso(prueba(50))] },
  { n: "4", nombre: "Crash", desc: "crash × 1 y 30 eventos: el consumidor muere entre el COMMIT y el ack, se reinicia y no se pierde nada.",
    pasos: [() => consumo(normal), colaVacia, () => fallas("crash", 1), () => lanzarPaso(prueba(30))] },
  { n: "5a", nombre: "Dup. con Msg-Id", desc: "100 eventos duplicando cada 5: NATS descarta los 20 duplicados por Nats-Msg-Id.",
    pasos: [() => consumo(normal), () => lanzarPaso(prueba(100, 0, 5))] },
  { n: "5b", nombre: "Dup. sin Msg-Id", desc: "Lo mismo sin Nats-Msg-Id: NATS los guarda y PostgreSQL los absorbe por la clave primaria.",
    pasos: [() => consumo(normal), () => lanzarPaso(prueba(100, 0, 5, true))] },
  { n: "6", nombre: "max_deliver", desc: "db_error × (5 × max_deliver) y 5 eventos: cada uno falla en todas sus entregas y termina en Rechazados. Con max_deliver 10 tarda ~25 s.",
    pasos: [() => consumo(normal), colaVacia, agotarMaxDeliver, () => lanzarPaso(prueba(5))] },
  { n: "7", nombre: "Ráfagas", desc: "Consumo a 50 msg/s y 1000 eventos: 10/s de base y ráfagas de 200 cada 10 s. La cola sube con cada ráfaga y baja entre ellas (dientes de sierra).",
    pasos: [() => consumo({ velocidad: 50, pausado: false }), () => lanzarPaso(prueba(1000, 10, 0, false, { rafaga_eventos: 200, rafaga_cada_s: 10 }))] },
  { n: "8", nombre: "Sin PubAck", desc: "100 eventos perdiendo el PubAck cada 10: el productor «muere» antes de la confirmación y reenvía el mismo evento; NATS descarta los 10 reenvíos por Nats-Msg-Id. Verificación 100 de 100.",
    pasos: [() => consumo(normal), () => lanzarPaso(prueba(100, 50, 0, false, { sin_puback_cada: 10 }))] },
  { n: "9", nombre: "Red a PG", desc: "300 eventos a 20/s y, a los 3 s, la red con PostgreSQL se corta 15 s: consultas colgadas hasta el timeout, nak, la cola crece y se vacía al volver la red. Verificación 300 de 300.",
    pasos: [() => consumo(normal), colaVacia, () => lanzarPaso(prueba(300, 20)), esperar(3000), () => fallas("red_bd", 0, 15)] },
  { n: "10", nombre: "Reinicio NATS", desc: "400 eventos a 40/s y, a los 3 s, NATS muere de golpe (kill) y vuelve a los 5 s. JetStream recupera el stream y el durable desde el disco; los PubAck que no llegaron cuentan como fallidos (pueden aparecer «de más» en la verificación).",
    pasos: [() => consumo(normal), colaVacia, () => lanzarPaso(prueba(400, 40)), esperar(3000), () => reiniciarNats("kill", 5)] },
  { n: "11", nombre: "Zombi", desc: "El bucle de consumo se cuelga 30 s con un lote tomado y se lanzan 200 eventos a 20/s: la API responde, la cola crece y a los 20 s /healthz da 503. Al volver, todo se guarda (los reentregados se absorben como duplicados).",
    pasos: [() => consumo(normal), colaVacia, () => fallas("zombi", 0, 30), () => lanzarPaso(prueba(200, 20))] },
  { n: "↺", nombre: "Restablecer", desc: "Reanuda el consumo sin límite y quita las fallas.", reset: true,
    pasos: [() => consumo(normal), () => fallas("ninguno", 0)] },
];

let scenarioBusy = false;
async function runScenario(e) {
  if (scenarioBusy) return;
  scenarioBusy = true;
  const buttons = $("e-lista").querySelectorAll("button");
  for (const b of buttons) b.disabled = true;
  $("e-estado").hidden = false;
  setMsg("e-msg", "");
  logEvent(`escenario ${e.n}: ${e.nombre}`);
  try {
    for (const paso of e.pasos) {
      if (!(await paso())) {
        if (!$("e-msg").textContent) {
          setMsg("e-msg", `El escenario ${e.n} se detuvo: revisa el mensaje del panel correspondiente.`, "bad");
        }
        return;
      }
    }
    setMsg("e-msg", e.desc, "ok");
  } finally {
    scenarioBusy = false;
    for (const b of buttons) b.disabled = false;
    $("e-estado").hidden = true;
  }
}

for (const e of ESCENARIOS) {
  const b = document.createElement("button");
  b.type = "button";
  b.className = "scen" + (e.reset ? " reset" : "");
  b.title = e.desc;
  const n = document.createElement("span");
  n.className = "n";
  n.textContent = e.n;
  b.append(n, e.nombre);
  b.addEventListener("click", () => runScenario(e));
  $("e-lista").append(b);
}

// ---------- pestañas ----------

const TABS = [["tab-filas", "v-filas"], ["tab-rech", "v-rech"]];
for (const [tab, view] of TABS) {
  $(tab).addEventListener("click", () => {
    for (const [t, v] of TABS) {
      $(t).setAttribute("aria-selected", String(t === tab));
      $(v).hidden = v !== view;
    }
    $("rech-help").hidden = tab !== "tab-rech";
  });
}

document.addEventListener("click", (ev) => {
  if (ev.target.closest(".help")) ev.preventDefault();
});

// ---------- formularios recordados ----------

const PERSIST = ["p-eventos", "p-tasa", "p-dup", "p-sinid", "p-sinack", "p-raf-ev", "p-raf-cada",
                 "p-tamano-unidad", "p-tamano", "p-datos", "x-modo", "x-cant", "n-modo", "n-caida"];
function saveForms() {
  const values = {};
  for (const id of PERSIST) values[id] = $(id).type === "checkbox" ? $(id).checked : $(id).value;
  save(localStorage, "poc-formularios", values);
}
(function restoreForms() {
  const values = load(localStorage, "poc-formularios", {});
  for (const id of PERSIST) {
    if (!(id in values)) continue;
    if ($(id).type === "checkbox") $(id).checked = !!values[id];
    else $(id).value = values[id];
  }
  for (const id of PERSIST) $(id).addEventListener("change", saveForms);
  tamanoMultPrev = Number($("p-tamano-unidad").value);
  syncTamanoUnidad();
  updateCarga();
  if ($("p-carga-resumen").textContent !== "mínima") $("p-carga").open = true;
  updateRafagas();
  if ($("p-rafagas-resumen").textContent !== "no") $("p-rafagas").open = true;
  syncFallaForm();
})();

// ---------- bucles de sondeo ----------

const loops = [];
function every(msInterval, fn) {
  let busy = false;
  const tick = async () => {
    if (busy || document.hidden) return; // no apila peticiones ni sondea en segundo plano
    busy = true;
    try { await fn(); } finally { busy = false; }
  };
  loops.push(tick);
  tick();
  setInterval(tick, msInterval);
}

document.addEventListener("visibilitychange", () => {
  if (document.hidden) return;
  prevCola = null; // el ritmo se recalcula desde la próxima lectura
  prevMet = null;
  for (const tick of loops) tick();
});

renderRegistro();
every(1000, pollCola);
every(2000, pollConsumidor);
every(1000, pollPrueba);
every(2000, pollVerificacion);
every(2000, pollNats);
window.addEventListener("resize", drawCharts);
