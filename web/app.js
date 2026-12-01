"use strict";
// Página de la PoC: sin librerías. Sondea la cola (productor) cada 1 s y el
// consumidor cada 2 s. Si el consumidor cae, la cola se sigue graficando
// porque la lee el productor directamente desde JetStream.
//
// Incluye: configuraciones distribuidas arriba, visualización interactiva de
// los 5 contenedores, ejecución separada o simultánea (productor/consumidor),
// peso de cola y tablas, eventos publicados en la cola, trazabilidad de los
// últimos 10 mensajes (NATS ↔ PostgreSQL), borrado de BD e historial con
// snapshots de gráficos y métricas.

const WINDOW_MS = 180_000; // 3 min de historia en vivo en los gráficos
const GAP_MS = 3_500;      // un hueco mayor corta la línea (p. ej. pestaña oculta)
const MAX_HISTORY = 20;    // cantidad máxima de snapshots guardados en localStorage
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
const shortId = (s) => (!s ? "" : s.length > 13 ? `${s.slice(0, 8)}…${s.slice(-4)}` : s);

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
let lastConsumerData = null;   // último GET /api/consumidor
let lastMetricsData = null;    // último GET /api/metricas
let lastRejectedData = null;   // último GET /api/rechazados
let lastNatsData = null;       // último GET /api/nats
let lastVerifData = null;      // última verificación visualizada {text, kind, e2eText, raw}
let currentTest = null;        // id de la prueba en curso
let lastTest = load(localStorage, "poc-ultima-prueba", null);
let lastSummary = null;
let verif = { id: null, done: false, bad: 0 };
let consumerPaused = false;
let redBdCortada = false;
let activeFaultMode = "";
let waitingManualConsumer = false;
let currentScenarioLabel = "";
let latNow = { p50: null, p95: null };
const emptyRates = () => ({ insertRate: null, redelRate: null, dupRate: null, errRate: null, nakRate: null, termRate: null, maxDelRate: null, ackRate: null, commitRate: null });
let metRates = emptyRates();
const seen = { productor: null, consumidor: null, pg: null, inicio: null, falla: null, rech: null,
                nats: null, bucle: null, durable: null };
let consumoFormInit = false;
let durableFormInit = false;
let actionSeq = 0;           // sube con cada acción: descarta sondeos ya en vuelo
const tracked = new Set();   // pruebas seguidas en esta pestaña (para el registro)

// Historial de snapshots
let history = load(localStorage, "poc-historial", []);
let activeSnapshot = null;   // null = en vivo; si no, objeto snapshot del historial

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
  if (!el) return;
  el.textContent = text || "";
  el.className = "msg" + (kind ? " " + kind : "");
  clearTimeout(msgTimers[id]);
  if (kind === "ok") msgTimers[id] = setTimeout(() => setMsg(id, ""), 6000);
}

function setBadge(id, text, kind) {
  const el = $(id);
  if (!el) return;
  el.textContent = text;
  el.className = "badge" + (kind ? " " + kind : "");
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

function bytesText(n) {
  if (n === null || n === undefined) return "–";
  if (n < 1024) return `${num(Math.round(n))} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(n < 10240 ? 1 : 0)} KiB`;
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(2)} MiB`;
  return `${(n / 1024 / 1024 / 1024).toFixed(2)} GiB`;
}

// ---------- modo de ejecución (separado vs simultáneo) ----------

function isSimultaneo() {
  return $("p-simultaneo").checked;
}

function syncExecMode() {
  const sim = isSimultaneo();
  setBadge("comp-modo-pill", sim ? "Inicio automático del consumidor" : "Inicio manual del consumidor", sim ? "ok" : "warn");
  $("modo-exec-hint").textContent = "Al habilitar, el consumidor se activa automáticamente con el productor";
  updateSepCallout();
}

function updateSepCallout() {
  const pending = lastQueue ? lastQueue.num_pending + lastQueue.num_ack_pending : 0;
  const show = !activeSnapshot && consumerPaused && (waitingManualConsumer || (!isSimultaneo() && pending > 0));
  $("sep-callout").hidden = !show;
  if (show) {
    $("sep-callout-text").textContent = pending > 0
      ? `Hay ${num(pending)} mensaje(s) esperando en la cola con el consumidor detenido (modo separado). Activa el consumidor manualmente para guardarlos en PostgreSQL.`
      : "El productor inició en modo separado con el consumidor pausado. Activa el consumidor manualmente cuando quieras procesar la cola.";
  }
}

$("p-simultaneo").addEventListener("change", () => {
  syncExecMode();
  saveForms();
  logEvent(isSimultaneo()
    ? "modo de ejecución: productor y consumidor simultáneos"
    : "modo de ejecución: productor y consumidor separados (manual)", "accion");
});

$("b-activar-cons-banner").addEventListener("click", async () => {
  waitingManualConsumer = false;
  await consumo({ pausado: false });
  updateSepCallout();
});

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

// ---------- visualización de componentes (contenedores) ----------

function setCardState(name, state, badgeText) {
  const card = $(`card-${name}`);
  const dot = $(`cd-${name}`);
  const badge = $(`cs-${name}`);
  if (!card) return;
  card.className = "comp-card" + (state ? ` is-${state}` : "");
  dot.className = "comp-dot" + (state ? ` ${state}` : "");
  badge.textContent = badgeText;
  badge.className = "badge" + (state === "active" ? " accent" : state ? ` ${state}` : "");
}

function updateComponents() {
  const lastSample = samples[samples.length - 1];
  const pubRate = lastSample && lastSample.pubRate !== null ? Math.round(lastSample.pubRate) : 0;
  const confRate = lastSample && lastSample.confRate !== null ? Math.round(lastSample.confRate) : 0;
  const insRate = lastSample && lastSample.insertRate !== null ? Math.round(lastSample.insertRate) : 0;

  // Producer
  const prodOk = seen.productor !== false;
  if (!prodOk) {
    setCardState("producer", "bad", "caído");
  } else if (currentTest) {
    setCardState("producer", "active", "publicando");
  } else {
    setCardState("producer", "ok", "en espera");
  }
  $("ca-start-prod").disabled = !!currentTest || !prodOk;
  $("ca-stop-prod").disabled = !prodOk;

  // NATS
  const natsUp = lastNatsData ? (lastNatsData.pid > 0 && !lastNatsData.reiniciando) : prodOk;
  const natsRestarting = lastNatsData && lastNatsData.reiniciando;
  const qTot = lastQueue ? lastQueue.num_pending + lastQueue.num_ack_pending : null;
  if (natsRestarting) {
    setCardState("nats", "warn", "reiniciando");
  } else if (!natsUp) {
    setCardState("nats", "bad", "caído");
  } else {
    setCardState("nats", qTot > 0 ? "active" : "ok", "activo");
  }

  // Consumer
  const consOk = seen.consumidor === true;
  const bucleOk = !lastMetricsData || !lastMetricsData.bucle || lastMetricsData.bucle.ok;
  if (seen.consumidor === false) {
    setCardState("consumer", "bad", "caído");
  } else if (!consOk) {
    setCardState("consumer", "", "conectando…");
  } else if (!bucleOk || activeFaultMode === "zombi") {
    setCardState("consumer", "bad", "zombi");
  } else if (consumerPaused) {
    setCardState("consumer", "warn", "detenido");
  } else {
    setCardState("consumer", activeFaultMode ? "warn" : "ok",
      activeFaultMode ? `falla: ${activeFaultMode}` : "consumiendo");
  }
  const toggleBtn = $("ca-toggle-cons");
  toggleBtn.textContent = consumerPaused ? "Iniciar consumidor" : "Detener consumidor";
  toggleBtn.className = consumerPaused ? "btn-mini resume" : "btn-mini warn-soft";
  toggleBtn.disabled = seen.consumidor === false;
  $("ca-clear-faults").hidden = !activeFaultMode;

  // Postgres
  const pgOk = lastConsumerData && lastConsumerData.conectado_pg;
  if (redBdCortada) {
    setCardState("postgres", "bad", "red cortada");
  } else if (seen.consumidor === false) {
    setCardState("postgres", "", "sin datos");
  } else if (pgOk) {
    setCardState("postgres", "ok", "conectado");
  } else {
    setCardState("postgres", "bad", "sin conexión");
  }
  const redBtn = $("ca-red-bd");
  redBtn.textContent = redBdCortada ? "Restaurar conexión BD" : "Cortar conexión BD";
  redBtn.className = redBdCortada ? "btn-mini ok-soft" : "btn-mini warn-soft";

  // Flechas del pipeline
  const arrPN = $("arr-prod-nats");
  arrPN.className = "pipe-arrow" + (pubRate > 0 ? " flowing" : !natsUp ? " cut" : "");
  $("arr-pub-rate").textContent = !natsUp ? "caído" : pubRate > 0 ? `${num(pubRate)}/s` : "0/s";

  const arrNC = $("arr-nats-cons");
  arrNC.className = "pipe-arrow" + (seen.consumidor === false || !bucleOk ? " cut" : consumerPaused ? " paused" : confRate > 0 ? " flowing" : "");
  $("arr-cons-state").textContent = seen.consumidor === false ? "caído" : !bucleOk ? "zombi" : consumerPaused ? "pausa" : confRate > 0 ? `${num(confRate)}/s` : "pull";

  const arrCP = $("arr-cons-pg");
  arrCP.className = "pipe-arrow" + (redBdCortada || (seen.consumidor && !pgOk) ? " cut" : insRate > 0 ? " flowing" : "");
  $("arr-pg-state").textContent = redBdCortada ? "cortada" : (seen.consumidor && !pgOk) ? "error" : insRate > 0 ? `${num(insRate)}/s` : "TCP";
}

// Acciones directas sobre los contenedores
$("comp-pipeline").addEventListener("click", async (ev) => {
  const btn = ev.target.closest("button[data-action]");
  if (!btn || btn.disabled) return;
  const act = btn.dataset.action;
  switch (act) {
    case "reload-data":
      for (const tick of loops) tick();
      logEvent("actualización manual solicitada", "accion");
      break;
    case "start-producer":
      submitPruebaForm();
      break;
    case "stop-producer":
      await detenerPrueba();
      break;
    case "restart-nats-kill": {
      const caida = intValue("n-caida");
      if (Number.isNaN(caida)) return setMsg("x-msg", "la caída debe ser un número entero de segundos", "bad");
      await reiniciarNats("kill", caida);
      break;
    }
    case "restart-nats-term": {
      const caida = intValue("n-caida");
      if (Number.isNaN(caida)) return setMsg("x-msg", "la caída debe ser un número entero de segundos", "bad");
      await reiniciarNats("term", caida);
      break;
    }
    case "purge-nats":
      await purgarColaNats();
      break;
    case "toggle-consumer":
      waitingManualConsumer = false;
      await consumo({ pausado: !consumerPaused });
      break;
    case "fault-crash":
      await fallas("crash", 1, 0);
      break;
    case "fault-zombi":
      await fallas("zombi", 0, 15);
      break;
    case "clear-faults":
      await fallas("ninguno", 0, 0);
      break;
    case "toggle-red-bd":
      if (redBdCortada) await fallas("ninguno", 0, 0);
      else await fallas("red_bd", 0, 15);
      break;
    case "fault-db-error":
      await fallas("db_error", 5, 0);
      break;
    case "clear-db":
      await borrarBaseDeDatos();
      break;
  }
});

// ---------- borrar base de datos y purgar cola ----------

async function borrarBaseDeDatos() {
  if (!window.confirm("¿Borrar todos los registros de PostgreSQL (tablas events y events_rechazados)?\n\nEsta acción ejecuta TRUNCATE TABLE y no se puede deshacer.")) {
    return false;
  }
  actionSeq++;
  const r = await api("POST", "/api/bd/borrar", undefined, 10000);
  if (!r.ok) {
    setMsg("x-msg", "No se pudo borrar la BD: " + errorText(r), "bad");
    return false;
  }
  const evN = r.data.events_borrados || 0;
  const rejN = r.data.rechazados_borrados || 0;
  const txt = `Base de datos borrada: ${num(evN)} eventos y ${num(rejN)} rechazados eliminados.`;
  setMsg("x-msg", txt, "ok");
  logEvent(`base de datos borrada (${num(evN)} events, ${num(rejN)} rechazados)`, "warn");
  verif = { id: verif.id, done: false, bad: 0 };
  pollConsumidor();
  pollColaEventos();
  return true;
}

async function purgarColaNats() {
  if (!window.confirm("¿Purgar todos los mensajes del stream EVENTS en NATS JetStream?")) {
    return false;
  }
  const r = await api("POST", "/api/cola/purgar", undefined, 6000);
  if (!r.ok) {
    setMsg("x-msg", "No se pudo purgar la cola: " + errorText(r), "bad");
    return false;
  }
  setMsg("x-msg", "Stream EVENTS purgado en NATS.", "ok");
  logEvent("stream EVENTS purgado manualmente en NATS", "warn");
  pollCola();
  pollColaEventos();
  return true;
}

// ---------- almacenamiento (peso de cola y tablas) ----------

function renderStorage(q, stor) {
  const streamBytes = q && q.stream_bytes !== undefined ? q.stream_bytes : null;
  const streamMax = q && q.stream_max_bytes ? q.stream_max_bytes : STREAM_MAX_BYTES;
  const dlqBytes = q && q.dlq_bytes !== undefined ? q.dlq_bytes : null;
  const dlqMsgs = q && q.dlq_msgs !== undefined ? q.dlq_msgs : null;

  if (streamBytes !== null) {
    const pct = streamMax > 0 ? Math.min(100, (100 * streamBytes) / streamMax) : 0;
    $("sz-stream").textContent = `${bytesText(streamBytes)} / ${bytesText(streamMax)} (${pct < 0.1 && streamBytes > 0 ? "<0.1" : pct.toFixed(1)}%)`;
    $("sz-stream-bar").style.width = `${pct}%`;
  } else {
    $("sz-stream").textContent = "–";
    $("sz-stream-bar").style.width = "0";
  }
  $("sz-dlq").textContent = dlqBytes !== null ? `${bytesText(dlqBytes)} (${num(dlqMsgs)} msgs)` : "–";

  if (stor) {
    const tablas = stor.events_total + stor.rechazados_total;
    $("sz-db").textContent = bytesText(stor.db_total);
    $("sz-events").textContent = `${bytesText(stor.events_total)} (${bytesText(stor.events_table)} + ${bytesText(stor.events_indexes)})`;
    $("sz-rech").textContent = `${bytesText(stor.rechazados_total)} (${bytesText(stor.rechazados_table)} + ${bytesText(stor.rechazados_indexes)})`;
    $("kpi-peso").textContent = `${bytesText(streamBytes)} / ${bytesText(tablas)}`;
    $("kpi-peso-foot").textContent = `NATS EVENTS · tablas PG (BD ${bytesText(stor.db_total)})`;
  } else {
    $("sz-db").textContent = "–";
    $("sz-events").textContent = "–";
    $("sz-rech").textContent = "–";
    $("kpi-peso").textContent = streamBytes !== null ? `${bytesText(streamBytes)} / –` : "–";
    $("kpi-peso-foot").textContent = "NATS EVENTS · tablas PG";
  }
}

// ---------- cola ----------

function renderQueueDetails(q) {
  if (!q) return;
  $("cola-total").textContent = num(q.num_pending + q.num_ack_pending);
  $("cola-pend").textContent = num(q.num_pending);
  $("cola-ack").textContent = num(q.num_ack_pending);
  $("cola-conf").textContent = num(q.confirmados);
  $("cola-redel").textContent = num(q.num_redelivered);
  $("cola-seq").textContent = num(q.last_seq);
  $("cola-stream-msgs").textContent = num(q.stream_msgs);
}

async function pollCola() {
  const r = await api("GET", "/api/cola", undefined, 2500);
  const now = Date.now();
  if (!r.ok) {
    setPill("st-productor", false, errorText(r));
    transition("productor", false, () => logEvent("el productor no responde", "bad"));
    if (!activeSnapshot) {
      $("cola-nota").textContent = "No se pudo leer la cola: " + errorText(r);
      $("cola-nota").className = "note bad";
    }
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
    if (!activeSnapshot) {
      renderQueueDetails(q);
      renderStorage(q, lastConsumerData ? lastConsumerData.tamano_bd : null);
      const nota = $("cola-nota");
      nota.className = "note";
      nota.textContent = q.consumer_existe ? "" : "El consumidor durable pg-writer aún no existe (se crea al arrancar el consumidor).";
    }
    if (q.consumer_existe) renderDurable(q);
  }
  while (samples.length && samples[0].t < now - WINDOW_MS) samples.shift();
  if (!activeSnapshot) {
    const last = samples[samples.length - 1];
    $("kpi-pub").textContent = last.pubRate === null ? "–" : num(Math.round(last.pubRate));
    $("kpi-conf").textContent = last.confRate === null ? "–" : num(Math.round(last.confRate));
    const peak = samples.reduce((m, s) => (s.pending === null ? m : Math.max(m, s.pending + s.ackPending)), 0);
    $("cola-peak").textContent = num(peak);
  }
  updateComponents();
  updateSepCallout();
  if (!activeSnapshot) drawCharts();
}

// ---------- eventos en la cola y trazabilidad (últimos 10) ----------

const expanded = {
  traza: new Set(),
  cola: new Set(),
  filas: new Set(),
  rech: new Set(),
};
const tableCache = { traza: null, cola: null, filas: null, rech: null };

function saveDetailScrolls(tbody) {
  const map = new Map();
  for (const dtr of tbody.querySelectorAll("tr.detail-row[data-detail-key]")) {
    const key = dtr.dataset.detailKey;
    const tops = [...dtr.querySelectorAll(".json-pre")].map((el) => el.scrollTop);
    if (tops.some((v) => v > 0)) map.set(key, tops);
  }
  return map;
}

function restoreDetailScrolls(tbody, map) {
  if (!map || !map.size) return;
  for (const dtr of tbody.querySelectorAll("tr.detail-row[data-detail-key]")) {
    const tops = map.get(dtr.dataset.detailKey);
    if (!tops) continue;
    const pres = dtr.querySelectorAll(".json-pre");
    tops.forEach((v, i) => { if (pres[i]) pres[i].scrollTop = v; });
  }
}

function prettyPayload(raw) {
  if (raw === null || raw === undefined || raw === "") return "(sin contenido)";
  if (typeof raw === "string") {
    try {
      const obj = JSON.parse(raw);
      if (obj && typeof obj === "object" && !Array.isArray(obj) && typeof obj.relleno === "string" && obj.relleno.length > 200) {
        obj.relleno = `${obj.relleno.slice(0, 200)}… (${obj.relleno.length} chars)`;
      }
      return JSON.stringify(obj, null, 2);
    } catch {
      return raw;
    }
  }
  return JSON.stringify(raw, null, 2);
}

function makeDetailBox(title, metaPairs, jsonContent) {
  const box = document.createElement("div");
  box.className = "detail-box";
  const h4 = document.createElement("h4");
  h4.textContent = title;
  box.append(h4);
  if (metaPairs && metaPairs.length) {
    const meta = document.createElement("div");
    meta.className = "detail-meta";
    for (const [k, v] of metaPairs) {
      const sp = document.createElement("span");
      sp.append(`${k}: `);
      const b = document.createElement("b");
      b.textContent = v;
      sp.append(b);
      meta.append(sp);
    }
    box.append(meta);
  }
  const pre = document.createElement("pre");
  pre.className = "json-pre";
  pre.textContent = typeof jsonContent === "string" ? jsonContent : prettyPayload(jsonContent);
  box.append(pre);
  return box;
}

function bindExpandable(tbody, tr, key, openSet, colSpan, buildDetail) {
  tr.classList.add("expandable");
  const firstCell = tr.cells[0];
  const caret = document.createElement("span");
  caret.className = "caret";
  caret.textContent = "▸";
  firstCell.prepend(caret);

  const insertDetail = () => {
    const dtr = document.createElement("tr");
    dtr.className = "detail-row";
    dtr.dataset.detailKey = key;
    const td = dtr.insertCell();
    td.colSpan = colSpan;
    td.append(buildDetail());
    tr.after(dtr);
    return dtr;
  };

  let detailRow = null;
  if (openSet.has(key)) {
    tr.classList.add("is-open");
    tr.setAttribute("aria-expanded", "true");
    detailRow = insertDetail();
  } else {
    tr.setAttribute("aria-expanded", "false");
  }

  tr.addEventListener("click", () => {
    if (openSet.has(key)) {
      openSet.delete(key);
      tr.classList.remove("is-open");
      tr.setAttribute("aria-expanded", "false");
      if (detailRow) { detailRow.remove(); detailRow = null; }
    } else {
      openSet.add(key);
      tr.classList.add("is-open");
      tr.setAttribute("aria-expanded", "true");
      detailRow = insertDetail();
    }
  });
}

function ackBadge(ack) {
  const b = document.createElement("span");
  if (ack === "ack") {
    b.className = "badge ok";
    b.textContent = "ack";
  } else if (ack === "sin_ack") {
    b.className = "badge warn";
    b.textContent = "sin ack";
  } else {
    b.className = "badge accent";
    b.textContent = "pendiente";
  }
  return b;
}

function renderQueueEvents(evs) {
  const sig = JSON.stringify(evs);
  if (sig === tableCache.cola) return;
  tableCache.cola = sig;
  const tbody = $("t-cola-ev");
  const scrolls = saveDetailScrolls(tbody);
  tbody.replaceChildren();
  if (!evs.length) return emptyRow(tbody, "sin eventos en la cola", 6);
  for (const e of evs) {
    const tr = tbody.insertRow();
    tr.insertCell().textContent = num(e.seq);
    const mid = tr.insertCell();
    if (e.msg_id) {
      const span = document.createElement("span");
      span.className = "mono-id";
      span.textContent = shortId(e.msg_id);
      span.title = e.msg_id;
      mid.append(span);
    } else {
      const b = document.createElement("span");
      b.className = "badge warn";
      b.textContent = "sin Msg-Id";
      mid.append(b);
    }
    const subj = tr.insertCell();
    const code = document.createElement("code");
    code.textContent = e.subject;
    subj.append(code);
    tr.insertCell().textContent = timeMs(e.time);
    tr.insertCell().append(ackBadge(e.ack));
    const bytes = tr.insertCell();
    bytes.className = "num";
    bytes.textContent = bytesText(e.bytes);

    bindExpandable(tbody, tr, String(e.seq), expanded.cola, 6, () => {
      const meta = [
        ["seq", num(e.seq)],
        ["subject", e.subject],
        ["ack", e.ack],
        ["bytes", bytesText(e.bytes)],
        ["Nats-Msg-Id", e.msg_id || "(sin cabecera)"],
        ["time", e.time],
      ];
      return makeDetailBox("Contenido en NATS JetStream (EVENTS)", meta, prettyPayload(e.payload));
    });
  }
  restoreDetailScrolls(tbody, scrolls);
}

function renderTrace(evs, traceRes) {
  const top10 = evs.slice(0, 10);
  const pgReachable = !!(traceRes && traceRes.ok && traceRes.data);
  const sig = JSON.stringify([top10, pgReachable ? traceRes.data : null]);
  if (sig === tableCache.traza) return;
  tableCache.traza = sig;
  const tbody = $("t-traza");
  const scrolls = saveDetailScrolls(tbody);
  tbody.replaceChildren();
  if (!top10.length) return emptyRow(tbody, "sin eventos en la cola para trazar", 7);

  const bySeq = new Map();
  const byEventId = new Map();
  const rejBySeq = new Map();

  if (pgReachable) {
    for (const row of traceRes.data.en_pg || []) {
      bySeq.set(row.stream_seq, row);
      if (row.event_id) byEventId.set(row.event_id, row);
    }
    for (const r of traceRes.data.rechazados || []) {
      rejBySeq.set(r.stream_seq, r);
    }
  }

  for (const e of top10) {
    const tr = tbody.insertRow();
    tr.insertCell().textContent = num(e.seq);

    const mid = tr.insertCell();
    const idShown = e.msg_id || e.event_id;
    if (idShown) {
      const sp = document.createElement("span");
      sp.className = "mono-id";
      sp.textContent = shortId(idShown);
      sp.title = e.msg_id ? `Nats-Msg-Id: ${e.msg_id}` : `event_id: ${e.event_id} (sin Nats-Msg-Id)`;
      mid.append(sp);
      if (!e.msg_id) {
        const tag = document.createElement("span");
        tag.className = "badge warn";
        tag.style.marginLeft = "4px";
        tag.textContent = "sin Id";
        mid.append(tag);
      }
    } else {
      mid.textContent = "–";
    }

    const subj = tr.insertCell();
    const code = document.createElement("code");
    code.textContent = e.subject.replace(/^poc\.events\./, "");
    code.title = e.subject;
    subj.append(code);

    const colaCell = tr.insertCell();
    colaCell.append(ackBadge(e.ack));
    const tSpan = document.createElement("span");
    tSpan.style.marginLeft = "6px";
    tSpan.style.color = "var(--muted)";
    tSpan.style.fontSize = "11.5px";
    tSpan.textContent = timeMs(e.time);
    colaCell.append(tSpan);

    const pgCell = tr.insertCell();
    const latCell = tr.insertCell();
    latCell.className = "num";
    const chainCell = tr.insertCell();

    const exact = bySeq.get(e.seq);
    const dupMatch = !exact && e.event_id ? byEventId.get(e.event_id) : null;
    const rej = rejBySeq.get(e.seq);

    if (!pgReachable) {
      const b = document.createElement("span");
      b.className = "badge bad";
      b.textContent = "PG sin respuesta";
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain">Cola (${e.ack}) <span class="trace-sep">&rarr;</span> <span class="c-bad">PG inaccesible</span></span>`;
    } else if (exact) {
      const b = document.createElement("span");
      b.className = "badge ok";
      b.textContent = "Guardado";
      pgCell.append(b);
      const tPg = document.createElement("span");
      tPg.style.marginLeft = "6px";
      tPg.style.color = "var(--muted)";
      tPg.style.fontSize = "11.5px";
      tPg.textContent = timeMs(exact.insertado_en);
      pgCell.append(tPg);
      latCell.textContent = ms(exact.lat_ms);
      chainCell.innerHTML = `<span class="trace-chain"><span class="c-ok">Cola (${e.ack})</span> <span class="trace-sep">&rarr;</span> <span class="c-ok">PG &#10004;</span></span>`;
    } else if (dupMatch) {
      const b = document.createElement("span");
      b.className = "badge accent";
      b.textContent = `Dup. (seq #${num(dupMatch.stream_seq)})`;
      b.title = "Mismo event_id ya insertado en PostgreSQL; absorbido por ON CONFLICT DO NOTHING.";
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain"><span class="c-acc">Cola (${e.ack})</span> <span class="trace-sep">&rarr;</span> <span class="c-acc">Absorbido PG</span></span>`;
    } else if (rej) {
      const b = document.createElement("span");
      b.className = "badge " + (rej.origen === "term" ? "bad" : "warn");
      b.textContent = `Rechazado (${rej.origen})`;
      b.title = rej.motivo;
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain">Cola <span class="trace-sep">&rarr;</span> <span class="c-bad">events_rechazados</span></span>`;
    } else if (e.ack === "pendiente") {
      const b = document.createElement("span");
      b.className = "badge";
      b.textContent = "Esperando consumo";
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain"><span class="c-warn">En cola</span> <span class="trace-sep">&rarr;</span> pendiente</span>`;
    } else if (e.ack === "sin_ack") {
      const b = document.createElement("span");
      b.className = "badge warn";
      b.textContent = "En vuelo (sin ack)";
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain"><span class="c-warn">Entregado sin ack</span> <span class="trace-sep">&rarr;</span> PG</span>`;
    } else {
      const b = document.createElement("span");
      b.className = "badge";
      b.textContent = "No está en BD";
      b.title = "El mensaje está confirmado en NATS pero no figura en PostgreSQL (p. ej. tras borrar BD).";
      pgCell.append(b);
      latCell.textContent = "–";
      chainCell.innerHTML = `<span class="trace-chain">Cola (ack) <span class="trace-sep">&rarr;</span> sin fila en PG</span>`;
    }

    bindExpandable(tbody, tr, String(e.seq), expanded.traza, 7, () => {
      const grid = document.createElement("div");
      grid.className = "detail-grid";

      const natsMeta = [
        ["seq", num(e.seq)],
        ["subject", e.subject],
        ["ack", e.ack],
        ["Nats-Msg-Id", e.msg_id || "(sin cabecera)"],
        ["bytes", bytesText(e.bytes)],
      ];
      grid.append(makeDetailBox("Mensaje en cola NATS (EVENTS)", natsMeta, prettyPayload(e.payload)));

      if (!pgReachable) {
        grid.append(makeDetailBox("Registro en PostgreSQL", [], "No se pudo consultar PostgreSQL (consumidor o BD sin respuesta)."));
      } else if (exact) {
        const pgMeta = [
          ["tabla", "events"],
          ["stream_seq", num(exact.stream_seq)],
          ["latencia E2E", ms(exact.lat_ms)],
          ["insertado_en", exact.insertado_en],
        ];
        grid.append(makeDetailBox("Registro en PostgreSQL (events)", pgMeta, exact));
      } else if (dupMatch) {
        const pgMeta = [
          ["tabla", "events (duplicado absorbido)"],
          ["seq original", num(dupMatch.stream_seq)],
          ["insertado_en", dupMatch.insertado_en],
        ];
        grid.append(makeDetailBox("Registro original en PostgreSQL (events)", pgMeta, dupMatch));
      } else if (rej) {
        const rejMeta = [
          ["tabla", "events_rechazados"],
          ["origen", rej.origen],
          ["entregas", num(rej.entregas)],
          ["rechazado_en", rej.rechazado_en],
        ];
        grid.append(makeDetailBox("Registro en PostgreSQL (events_rechazados)", rejMeta, rej));
      } else {
        const msg = e.ack === "pendiente"
          ? "El mensaje aún está en la cola NATS esperando a que el consumidor lo lea."
          : e.ack === "sin_ack"
          ? "El mensaje fue entregado al consumidor pero aún no se confirmó el COMMIT/ack."
          : "No existe fila para este mensaje en PostgreSQL (p. ej. la base de datos fue borrada después del consumo).";
        grid.append(makeDetailBox("Registro en PostgreSQL", [], msg));
      }

      return grid;
    });
  }
  restoreDetailScrolls(tbody, scrolls);
}

async function pollColaEventos() {
  const r = await api("GET", "/api/cola/eventos?limit=10", undefined, 3000);
  if (!r.ok) return;
  const evs = (r.data && r.data.eventos) || [];
  renderQueueEvents(evs);
  if (!evs.length) {
    renderTrace([], { ok: true, data: { en_pg: [], rechazados: [] } });
    return;
  }
  const seqs = evs.map((e) => e.seq);
  const event_ids = evs.map((e) => e.event_id).filter(Boolean);
  const tr = await api("POST", "/api/trazabilidad", { seqs, event_ids }, 3500);
  renderTrace(evs, tr);
}

// ---------- durable pg-writer (ack_wait, max_deliver) ----------

const maxDeliverText = (n) => (n === -1 ? "sin límite" : num(n));

function renderDurable(q) {
  if (!durableFormInit) {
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

function setNatsRestartDisabled(disabled) {
  for (const btn of document.querySelectorAll('#card-nats button[data-action^="restart-nats-"]')) {
    btn.disabled = disabled;
  }
}

async function pollNats() {
  const r = await api("GET", "/api/nats", undefined, 2500);
  if (!r.ok) {
    if (r.status === 501) {
      setPill("st-nats", true, "sin control de natsvisor");
      setNatsRestartDisabled(true);
      lastNatsData = null;
      updateComponents();
      return;
    }
    setPill("st-nats", false, `natsvisor: ${errorText(r)}`);
    lastNatsData = { pid: 0, reiniciando: false };
    updateComponents();
    return;
  }
  const n = r.data;
  lastNatsData = n;
  setNatsRestartDisabled(false);
  const arriba = n.pid > 0 && !n.reiniciando;
  let title = arriba ? `nats-server en marcha (pid ${n.pid}, arranque ${n.arranques})` : "nats-server detenido (reinicio en curso)";
  if (!arriba && n.caida_hasta_ns) {
    const s = Math.max(0, Math.ceil((n.caida_hasta_ns / 1e6 - Date.now()) / 1000));
    title += `, vuelve en ~${s} s`;
  }
  setPill("st-nats", arriba, title);
  transition("nats", arriba, (_, ok) => logEvent(ok ? "nats-server volvió a arrancar" : "nats-server detenido", ok ? "ok" : "bad"));
  updateComponents();
}

async function reiniciarNats(modo, caida_s) {
  const r = await api("POST", "/api/nats/reiniciar", { modo, caida_s });
  if (!r.ok) {
    setMsg("x-msg", errorText(r), "bad");
    return false;
  }
  setMsg("x-msg", `Reiniciando NATS (${modo}, caída ${num(caida_s)} s).`, "ok");
  logEvent(`reinicio de NATS: ${modo}, caída ${num(caida_s)} s`, "warn");
  seen.nats = false;
  pollNats();
  return true;
}

// ---------- gráficos (canvas, en vivo o desde snapshot) ----------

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
  for (const m of [1, 1.2, 2, 4, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

function chartDataSource() {
  if (activeSnapshot) {
    const s = activeSnapshot.samples || [];
    const evs = activeSnapshot.registro || [];
    let tMin = activeSnapshot.tMin;
    let tMax = activeSnapshot.tMax;
    if (!tMin || !tMax || tMax <= tMin) {
      if (s.length >= 2) {
        tMin = s[0].t;
        tMax = s[s.length - 1].t;
      } else {
        const ref = s.length ? s[0].t : activeSnapshot.savedAt;
        tMin = ref - 15_000;
        tMax = ref + 5_000;
      }
    }
    if (tMax - tMin < 5000) tMax = tMin + 5000;
    return { list: s, events: evs, tMin, tMax, isSnap: true };
  }
  const tMax = Date.now();
  return { list: samples, events: registro, tMin: tMax - WINDOW_MS, tMax, isSnap: false };
}

function geometry(canvas, src) {
  const w = canvas.clientWidth, h = canvas.clientHeight;
  const left = 56, right = 8, top = 10, bottom = 20;
  const span = Math.max(1, src.tMax - src.tMin);
  const pw = w - left - right, ph = h - top - bottom;
  return { w, h, left, top, pw, ph, tMin: src.tMin, tMax: src.tMax, span, x: (t) => left + (pw * (t - src.tMin)) / span };
}

function nearestSample(list, t) {
  let best = null;
  for (const s of list) if (!best || Math.abs(s.t - t) < Math.abs(best.t - t)) best = s;
  return best && Math.abs(best.t - t) <= GAP_MS ? best : null;
}

function drawChart(id) {
  const canvas = $(id);
  const cfg = CHARTS[id];
  const tip = canvas.parentElement.querySelector(".tip");
  const dpr = window.devicePixelRatio || 1;
  const src = chartDataSource();
  const g = geometry(canvas, src);
  if (g.w === 0) return;
  if (canvas.width !== Math.round(g.w * dpr) || canvas.height !== Math.round(g.h * dpr)) {
    canvas.width = Math.round(g.w * dpr);
    canvas.height = Math.round(g.h * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, g.w, g.h);

  let maxV = 0;
  for (const s of src.list) {
    for (const ser of cfg.series) {
      const v = s[ser.key];
      if (v !== null && v !== undefined && v > maxV) maxV = v;
    }
  }
  let yMax = niceMax(maxV * 1.05);
  if (cfg.integer && yMax % 4 !== 0) yMax = Math.max(4, Math.ceil(yMax / 4) * 4);
  const y = (v) => g.top + g.ph - (g.ph * v) / yMax;

  // Líneas horizontales de rejilla (0%, 25%, 50%, 75%, 100%) y ejes.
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
  if (src.isSnap) {
    const snapLabels = [
      [0, hora(g.tMin), "left"],
      [g.span / 3, hora(g.tMin + g.span / 3), "center"],
      [(2 * g.span) / 3, hora(g.tMin + (2 * g.span) / 3), "center"],
      [g.span, hora(g.tMax), "right"],
    ];
    for (const [dt, text, align] of snapLabels) {
      ctx.textAlign = align;
      ctx.fillText(text, g.x(g.tMin + dt), g.top + g.ph + 5);
    }
  } else {
    const labels = [[0, "−3 min", "left"], [60_000, "−2 min", "center"], [120_000, "−1 min", "center"], [WINDOW_MS, "ahora", "right"]];
    for (const [dt, text, align] of labels) {
      ctx.textAlign = align;
      ctx.fillText(text, g.x(g.tMin + dt), g.top + g.ph + 5);
    }
  }

  // Marcas del registro: línea punteada vertical y un triángulo arriba.
  for (const e of src.events) {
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

  // Series.
  for (const ser of cfg.series) {
    ctx.strokeStyle = css(ser.color);
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.beginPath();
    let prevT = null;
    for (const s of src.list) {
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
  const sample = hx === undefined ? null : nearestSample(src.list, g.tMin + ((hx - g.left) / g.pw) * g.span);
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
  renderTip(tip, cfg, sample, src.events, sx, g.w);
}

function renderTip(tip, cfg, sample, events, sx, width) {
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
  for (const e of events) {
    if (Math.abs(e.t - sample.t) > 1500) continue;
    const ev = document.createElement("div");
    ev.className = "ev";
    ev.textContent = e.text;
    tip.append(ev);
  }
  tip.hidden = false;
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

function renderConsumerMetrics(d, rejTotals) {
  if (!d) return;
  const b = d.bucle || { ok: true, latido_hace_s: null };
  $("m-bucle").textContent = b.latido_hace_s === null ? "–"
    : b.ok ? `da vueltas (latido hace ${b.latido_hace_s.toFixed(1)} s)`
    : `colgado: sin latido hace ${num(Math.round(b.latido_hace_s))} s (/healthz da 503)`;
  $("m-bucle").className = b.ok ? "" : "bad-text";
  $("m-ins").textContent = num(d.inserted);
  $("m-dup").textContent = num(d.duplicates_absorbed);
  $("m-redel").textContent = num(d.redelivered);
  $("m-err").textContent = `${num(d.naked)} / ${num(d.termed)} / ${num(d.errors)}`;
  $("m-commits").textContent = num(d.batch_commits);
  $("m-lat").textContent = d.muestras ? `${ms(d.p50)} / ${ms(d.p95)} / ${ms(d.p99)}` : "–";
  $("kpi-e2e").textContent = d.muestras ? ms(d.p95) : "–";
  if (rejTotals) {
    $("m-rej").textContent = `${num(rejTotals.term)} / ${num(rejTotals.max_deliver)}`;
  }
}

async function pollConsumidor() {
  const seq = actionSeq;
  const [r, m, x] = await Promise.all([
    api("GET", "/api/consumidor", undefined, 3500),
    api("GET", "/api/metricas", undefined, 3500),
    api("GET", "/api/rechazados", undefined, 3500),
  ]);
  if (seq !== actionSeq) return;
  if (!r.ok) {
    setPill("st-consumidor", false, errorText(r));
    setPill("st-pg", false, "desconocido: el consumidor no responde");
    setBadge("c-estado", "consumidor caído", "bad");
    transition("consumidor", false, () => logEvent("el consumidor no responde", "bad"));
    lastConsumerData = null;
  } else {
    const c = r.data;
    lastConsumerData = c;
    setPill("st-consumidor", true, "el consumidor responde");
    transition("consumidor", true, () => logEvent("el consumidor responde", "ok"));
    setPill("st-pg", c.conectado_pg, c.conectado_pg ? "PostgreSQL responde" : "PostgreSQL no responde");
    transition("pg", c.conectado_pg, (_, ok) => logEvent(ok ? "PostgreSQL disponible" : "PostgreSQL no responde", ok ? "ok" : "bad"));
    if (!activeSnapshot) {
      $("c-filas").textContent = num(c.total_filas);
      renderStorage(lastQueue, c.tamano_bd);
    }
    renderRows(c.filas || []);
  }
  if (!m.ok) {
    if (!activeSnapshot) $("kpi-e2e").textContent = "–";
    latNow = { p50: null, p95: null };
    prevMet = null;
    metRates = emptyRates();
    lastMetricsData = null;
    redBdCortada = false;
    activeFaultMode = "";
  } else {
    const d = m.data;
    lastMetricsData = d;
    redBdCortada = !!d.red_bd_cortada;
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
    if (!consumerPaused) waitingManualConsumer = false;
    const b = d.bucle || { ok: true, latido_hace_s: null };
    if (r.ok) {
      if (!b.ok) setBadge("c-estado", `bucle colgado: sin latido hace ${num(Math.round(b.latido_hace_s))} s`, "bad");
      else setBadge("c-estado", consumoText(d), d.pausado ? "warn" : "ok");
    }
    transition("bucle", b.ok, (_, ok) => logEvent(ok
      ? "el bucle de consumo volvió a dar vueltas"
      : `el bucle de consumo está colgado: la API responde pero no procesa (sin latido hace ${num(Math.round(b.latido_hace_s))} s)`,
    ok ? "ok" : "bad"));
    if (!consumoFormInit) {
      $("c-vel").value = d.velocidad;
      $("c-lote").value = d.lote;
      $("c-commit").checked = d.commit_lote;
      consumoFormInit = true;
    }
    transition("inicio", d.inicio_ns, () => logEvent("el consumidor se reinició (contadores en cero)", "warn"));
    const w = d.ventana_5s || {};
    latNow = w.muestras ? { p50: w.p50, p95: w.p95 } : { p50: null, p95: null };
    const f = d.fallas || {};
    const activa = f.modo && f.modo !== "ninguno";
    activeFaultMode = activa ? f.modo : "";
    if (activa) setBadge("x-activa", `${f.modo}: quedan ${num(f.restantes)}${f.unidad === "s" ? " s" : ""}`, "warn");
    else setBadge("x-activa", "ninguna");
    transition("falla", activeFaultMode, (prev, now) => {
      if (prev && !now) logEvent(`la falla ${prev} se agotó`, "ok");
    });
    if (!activeSnapshot) {
      renderConsumerMetrics(d, x.ok ? x.data.total : (lastRejectedData ? lastRejectedData.total : null));
    }
  }
  if (x.ok) {
    lastRejectedData = x.data;
    const tot = x.data.total;
    if (!activeSnapshot) $("m-rej").textContent = `${num(tot.term)} / ${num(tot.max_deliver)}`;
    const n = tot.term + tot.max_deliver;
    const count = $("rech-total");
    count.textContent = num(n);
    count.className = "count" + (n ? " bad" : "");
    transition("rech", n, (prev, now) => {
      if (now > prev) logEvent(`${num(now - prev)} mensaje(s) rechazado(s): ver la pestaña Rechazados`, "bad");
    });
    renderRejected(x.data.ultimos || []);
  }
  updateComponents();
  updateSepCallout();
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
  const sig = JSON.stringify(rows);
  if (sig === tableCache.filas) return;
  tableCache.filas = sig;
  const tbody = $("t-filas");
  const scrolls = saveDetailScrolls(tbody);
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

    const key = String(f.event_id || f.stream_seq);
    bindExpandable(tbody, tr, key, expanded.filas, 6, () => {
      const meta = [
        ["event_id", f.event_id || "–"],
        ["stream_seq", num(f.stream_seq)],
        ["prueba_id", f.prueba_id || "–"],
        ["insertado_en", f.insertado_en],
      ];
      return makeDetailBox("Registro completo en PostgreSQL (events)", meta, f);
    });
  }
  restoreDetailScrolls(tbody, scrolls);
}

function renderRejected(rows) {
  const sig = JSON.stringify(rows);
  if (sig === tableCache.rech) return;
  tableCache.rech = sig;
  const tbody = $("t-rech");
  const scrolls = saveDetailScrolls(tbody);
  tbody.replaceChildren();
  if (!rows.length) return emptyRow(tbody, "sin rechazos");
  for (const f of rows) {
    const tr = tbody.insertRow();
    tr.title = "Haz clic para expandir y ver el contenido del rechazo";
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

    const key = `${f.stream_seq}:${f.origen}`;
    bindExpandable(tbody, tr, key, expanded.rech, 5, () => {
      const meta = [
        ["stream_seq", num(f.stream_seq)],
        ["origen", f.origen],
        ["entregas", num(f.entregas)],
        ["prueba_id", f.prueba_id || "–"],
        ["rechazado_en", f.rechazado_en],
      ];
      const payloadTxt = f.payload === null
        ? "(el mensaje original ya no está en el stream)"
        : prettyPayload(f.payload);
      return makeDetailBox("Detalle del rechazo y mensaje original (events_rechazados)", meta, payloadTxt);
    });
  }
  restoreDetailScrolls(tbody, scrolls);
}

// ---------- historial de pruebas con snapshots ----------

function compactSample(s) {
  const r2 = (v) => (v === null || v === undefined ? null : Math.round(v * 100) / 100);
  return {
    t: s.t, pending: s.pending, ackPending: s.ackPending,
    pubRate: r2(s.pubRate), confRate: r2(s.confRate), insertRate: r2(s.insertRate),
    latP50: r2(s.latP50), latP95: r2(s.latP95),
    redelRate: r2(s.redelRate), dupRate: r2(s.dupRate), qRedel: s.qRedel,
    errRate: r2(s.errRate), nakRate: r2(s.nakRate), termRate: r2(s.termRate), maxDelRate: r2(s.maxDelRate),
    ackRate: r2(s.ackRate), commitRate: r2(s.commitRate),
  };
}

function describeRunLabel(s, scen) {
  if (!s) return "Snapshot manual";
  const p = s.params || {};
  const tasaTxt = p.tasa ? `@ ${num(p.tasa)}/s` : (p.rafaga_eventos ? "solo ráfagas" : "sin pausa");
  const base = `${num(s.solicitados)} ev ${tasaTxt}`;
  return scen ? `${scen} (${base})` : base;
}

function captureSnapshot(summary, verifInfo, labelOverride) {
  const now = Date.now();
  const id = summary ? summary.id : `manual-${now}`;
  const startMs = summary && summary.inicio_ns ? Math.round(summary.inicio_ns / 1e6) : (samples.length ? samples[0].t : now - 30_000);
  const tMin = Math.max(samples.length ? samples[0].t : startMs - 4000, startMs - 4000);
  const tMax = now;

  const snapSamples = samples.filter((pt) => pt.t >= tMin && pt.t <= tMax).map(compactSample);
  const snapEvents = registro.filter((e) => e.t >= tMin && e.t <= tMax);

  const existingIdx = history.findIndex((h) => h.id === id);
  const prev = existingIdx >= 0 ? history[existingIdx] : null;

  const snap = {
    id,
    savedAt: prev ? prev.savedAt : now,
    tMin: prev ? Math.min(prev.tMin, tMin) : tMin,
    tMax,
    label: labelOverride || (prev ? prev.label : describeRunLabel(summary, currentScenarioLabel)),
    summary: summary ? JSON.parse(JSON.stringify(summary)) : null,
    verif: verifInfo ? JSON.parse(JSON.stringify(verifInfo)) : (prev ? prev.verif : null),
    consumer: lastMetricsData ? JSON.parse(JSON.stringify(lastMetricsData)) : (prev ? prev.consumer : null),
    rejectedTotals: lastRejectedData ? JSON.parse(JSON.stringify(lastRejectedData.total)) : (prev ? prev.rejectedTotals : null),
    queue: lastQueue ? JSON.parse(JSON.stringify(lastQueue)) : (prev ? prev.queue : null),
    storage: lastConsumerData && lastConsumerData.tamano_bd ? JSON.parse(JSON.stringify(lastConsumerData.tamano_bd)) : (prev ? prev.storage : null),
    totalFilas: lastConsumerData ? lastConsumerData.total_filas : (prev ? prev.totalFilas : null),
    samples: snapSamples.length >= (prev ? prev.samples.length : 0) ? snapSamples : prev.samples,
    registro: snapEvents.length >= (prev ? prev.registro.length : 0) ? snapEvents : prev.registro,
  };

  if (existingIdx >= 0) history[existingIdx] = snap;
  else history.unshift(snap);
  if (history.length > MAX_HISTORY) history = history.slice(0, MAX_HISTORY);
  save(localStorage, "poc-historial", history);
  renderHistory();
  if (activeSnapshot && activeSnapshot.id === snap.id) {
    activeSnapshot = snap;
    renderSnapshotView(snap);
  }
}

function renderHistory() {
  const tbody = $("t-historial");
  tbody.replaceChildren();
  if (!history.length) {
    return emptyRow(tbody, "Aún no hay snapshots guardados. Lanza una prueba o guarda un snapshot manual.", 8);
  }
  for (const h of history) {
    const tr = tbody.insertRow();
    const isViewing = activeSnapshot && activeSnapshot.id === h.id;
    if (isViewing) tr.className = "snap-active";

    tr.insertCell().textContent = hora(h.savedAt);
    const lbl = tr.insertCell();
    lbl.textContent = h.label;
    lbl.title = `ID: ${h.id}`;

    const stCell = tr.insertCell();
    const stB = document.createElement("span");
    const est = h.summary ? h.summary.estado : "manual";
    stB.className = "badge " + (est === "terminada" ? "ok" : est === "detenida" ? "warn" : "accent");
    stB.textContent = est;
    stCell.append(stB);

    const verCell = tr.insertCell();
    const vb = document.createElement("span");
    if (h.verif && h.verif.text) {
      vb.className = "badge " + (h.verif.kind || "");
      vb.textContent = h.verif.shortText || h.verif.text;
      vb.title = h.verif.text;
    } else {
      vb.className = "badge";
      vb.textContent = "sin verificar";
    }
    verCell.append(vb);

    const tasaCell = tr.insertCell();
    tasaCell.className = "num";
    tasaCell.textContent = h.summary ? `${num(Math.round(h.summary.tasa_real))} ev/s` : "–";

    const e2eCell = tr.insertCell();
    e2eCell.className = "num";
    const e2eP95 = (h.verif && h.verif.raw && h.verif.raw.lat_e2e_ms)
      ? h.verif.raw.lat_e2e_ms.p95
      : (h.consumer && h.consumer.muestras ? h.consumer.p95 : null);
    e2eCell.textContent = ms(e2eP95);

    const sampCell = tr.insertCell();
    sampCell.className = "num";
    sampCell.textContent = num((h.samples || []).length);

    const actCell = tr.insertCell();
    const bView = document.createElement("button");
    bView.type = "button";
    bView.className = isViewing ? "btn-mini" : "btn-mini secondary";
    bView.textContent = isViewing ? "Viendo" : "Ver snapshot";
    bView.addEventListener("click", () => {
      if (isViewing) exitSnapshotMode();
      else openSnapshot(h.id);
    });
    const bDel = document.createElement("button");
    bDel.type = "button";
    bDel.className = "btn-mini danger-soft";
    bDel.style.marginLeft = "5px";
    bDel.textContent = "✕";
    bDel.title = "Eliminar snapshot";
    bDel.addEventListener("click", () => {
      if (activeSnapshot && activeSnapshot.id === h.id) exitSnapshotMode();
      history = history.filter((item) => item.id !== h.id);
      save(localStorage, "poc-historial", history);
      renderHistory();
    });
    actCell.append(bView, bDel);
  }
}

function renderSnapshotView(snap) {
  $("snapshot-banner").hidden = false;
  $("snapshot-banner-text").textContent = `${snap.label} (${hora(snap.savedAt)}) — Gráficos y métricas congelados de esta prueba.`;
  $("h-ultima-prueba").textContent = "Snapshot de prueba";
  $("r-snap-badge").hidden = false;
  $("sep-callout").hidden = true;

  if (snap.summary) {
    renderSummary(snap.summary);
  } else {
    $("p-resumen").hidden = true;
    $("p-vacio").hidden = false;
  }
  if (snap.verif) {
    setBadge("r-verif", snap.verif.text, snap.verif.kind || "");
    $("r-e2e").textContent = snap.verif.e2eText || "–";
  } else {
    setBadge("r-verif", "sin datos en snapshot", "");
    $("r-e2e").textContent = "–";
  }
  if (snap.consumer) {
    renderConsumerMetrics(snap.consumer, snap.rejectedTotals);
  }
  if (snap.queue) {
    renderQueueDetails(snap.queue);
  }
  renderStorage(snap.queue, snap.storage);
  $("c-filas").textContent = num(snap.totalFilas);

  const sList = snap.samples || [];
  const lastPt = sList[sList.length - 1];
  const peak = sList.reduce((m, pt) => (pt.pending === null ? m : Math.max(m, pt.pending + pt.ackPending)), 0);
  $("cola-peak").textContent = num(peak);
  $("kpi-pub").textContent = snap.summary ? num(Math.round(snap.summary.tasa_real)) : (lastPt && lastPt.pubRate !== null ? num(Math.round(lastPt.pubRate)) : "–");
  $("kpi-conf").textContent = lastPt && lastPt.confRate !== null ? num(Math.round(lastPt.confRate)) : "–";
  if (snap.verif && snap.verif.raw && snap.verif.raw.lat_e2e_ms) {
    $("kpi-e2e").textContent = ms(snap.verif.raw.lat_e2e_ms.p95);
  }
  $("cola-nota").textContent = "";
  renderHistory();
  drawCharts();
}

function openSnapshot(id) {
  const snap = history.find((h) => h.id === id);
  if (!snap) return;
  activeSnapshot = snap;
  renderSnapshotView(snap);
  $("snapshot-banner").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function exitSnapshotMode() {
  activeSnapshot = null;
  $("snapshot-banner").hidden = true;
  $("h-ultima-prueba").textContent = "Última prueba";
  $("r-snap-badge").hidden = true;

  if (lastSummary) renderSummary(lastSummary);
  else {
    $("p-resumen").hidden = true;
    $("p-vacio").hidden = false;
  }
  if (lastVerifData) {
    setBadge("r-verif", lastVerifData.text, lastVerifData.kind);
    $("r-e2e").textContent = lastVerifData.e2eText;
  }
  if (lastMetricsData) renderConsumerMetrics(lastMetricsData, lastRejectedData ? lastRejectedData.total : null);
  if (lastQueue) renderQueueDetails(lastQueue);
  renderStorage(lastQueue, lastConsumerData ? lastConsumerData.tamano_bd : null);
  if (lastConsumerData) $("c-filas").textContent = num(lastConsumerData.total_filas);
  const last = samples[samples.length - 1];
  if (last) {
    $("kpi-pub").textContent = last.pubRate === null ? "–" : num(Math.round(last.pubRate));
    $("kpi-conf").textContent = last.confRate === null ? "–" : num(Math.round(last.confRate));
  }
  const peak = samples.reduce((m, s) => (s.pending === null ? m : Math.max(m, s.pending + s.ackPending)), 0);
  $("cola-peak").textContent = num(peak);
  updateSepCallout();
  renderHistory();
  drawCharts();
}

$("b-volver-vivo").addEventListener("click", exitSnapshotMode);
$("b-save-snap").addEventListener("click", () => {
  captureSnapshot(lastSummary, lastVerifData, lastSummary ? `Manual · ${describeRunLabel(lastSummary, "")}` : `Snapshot manual ${hora(Date.now())}`);
  logEvent("snapshot manual guardado en el historial", "ok");
});
$("b-clear-hist").addEventListener("click", () => {
  if (!history.length) return;
  if (!window.confirm("¿Eliminar todos los snapshots del historial de pruebas?")) return;
  if (activeSnapshot) exitSnapshotMode();
  history = [];
  save(localStorage, "poc-historial", history);
  renderHistory();
});

// ---------- pruebas y verificación ----------

function renderSummary(s) {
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
  const id = currentTest || (lastSummary ? null : lastTest);
  if (!id) return;
  const r = await api("GET", `/api/prueba/${encodeURIComponent(id)}`, undefined, 2500);
  if (!r.ok) {
    if (r.status === 404) {
      if (currentTest) {
        setMsg("p-msg", "El productor se reinició: la prueba en curso se perdió.", "bad");
        logEvent("el productor ya no conoce la prueba en curso (¿se reinició?)", "bad");
      }
      if (id === lastTest) {
        lastTest = null;
        save(localStorage, "poc-ultima-prueba", null);
      }
      currentTest = null;
      updateComponents();
      return;
    }
    if (currentTest) setMsg("p-msg", errorText(r), "bad");
    return;
  }
  const s = r.data;
  lastSummary = s;
  if (!activeSnapshot) renderSummary(s);
  if (s.estado === "corriendo") {
    currentTest = s.id;
    tracked.add(s.id);
  } else if (currentTest) {
    setMsg("p-msg", `Prueba ${s.estado}.`, s.fallidos ? "bad" : "ok");
    logEvent(`prueba ${s.estado}: ${num(s.publicados)} publicados a ${num(Math.round(s.tasa_real))} ev/s`,
             s.fallidos ? "bad" : "accion");
    currentTest = null;
    captureSnapshot(s, lastVerifData);
  }
  updateComponents();
}

async function pollVerificacion() {
  const s = lastSummary;
  if (!s || (verif.id === s.id && verif.done)) return;
  if (verif.id !== s.id) verif = { id: s.id, done: false, bad: 0 };
  const url = `/api/verificacion/${encodeURIComponent(s.id)}`;
  let r = await api("GET", url + "?latencia=0", undefined, 30000);
  if (!r.ok) {
    lastVerifData = { text: `sin datos: ${errorText(r)}`, shortText: "sin datos", kind: "", e2eText: "–", raw: null };
    if (!activeSnapshot) setBadge("r-verif", lastVerifData.text, "");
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
  const e2eText = l ? `${ms(l.p50)} / ${ms(l.p95)} / ${ms(l.p99)}` : "–";

  if (!running && faltan === 0) {
    const extra = got > s.publicados ? ` (${num(got - s.publicados)} de más: PubAck fallido o rechazo de uno ya guardado)` : "";
    const text = `completa: ${num(v.en_pg)} mensajes en PostgreSQL${rech ? ` + ${num(rech)} rechazados` : ""} - 0 perdidos${extra}`;
    const shortText = `${num(v.en_pg)} en PG${rech ? ` + ${num(rech)} rech.` : ""} · 0 perd.`;
    const kind = rech ? "warn" : "ok";
    lastVerifData = { text, shortText, kind, e2eText, raw: v };
    if (!activeSnapshot) {
      setBadge("r-verif", text, kind);
      $("r-e2e").textContent = e2eText;
    }
    verif.done = true;
    if (tracked.has(s.id)) logEvent(`verificación ${text}`, kind);
    captureSnapshot(s, lastVerifData);
  } else if (running || busy) {
    verif.bad = 0;
    const text = `en tránsito: ${num(got)} de ${num(s.publicados)}`;
    lastVerifData = { text, shortText: `${num(got)}/${num(s.publicados)}`, kind: "", e2eText, raw: v };
    if (!activeSnapshot) {
      setBadge("r-verif", text, "");
      $("r-e2e").textContent = e2eText;
    }
  } else if (++verif.bad >= 3) {
    const text = `faltan ${num(faltan)} con la cola vacía`;
    lastVerifData = { text, shortText: `faltan ${num(faltan)}`, kind: "bad", e2eText, raw: v };
    if (!activeSnapshot) {
      setBadge("r-verif", text, "bad");
      $("r-e2e").textContent = e2eText;
    }
    if (verif.bad === 3 && tracked.has(s.id)) logEvent(`verificación: faltan ${num(faltan)} eventos en PostgreSQL`, "bad");
  }
}

async function lanzar(body) {
  if (activeSnapshot) exitSnapshotMode();
  $("ca-start-prod").disabled = true;
  const r = await api("POST", "/api/prueba", body);
  if (r.status !== 201) {
    updateComponents();
    setMsg("p-msg", errorText(r), "bad");
    return false;
  }
  currentTest = lastTest = r.data.id;
  tracked.add(lastTest);
  save(localStorage, "poc-ultima-prueba", lastTest);
  lastSummary = null;
  updateComponents();
  lastVerifData = { text: "en tránsito", shortText: "en tránsito", kind: "", e2eText: "–", raw: null };
  verif = { id: null, done: false, bad: 0 };
  setBadge("r-verif", "en tránsito", "");
  $("r-e2e").textContent = "–";
  setMsg("p-msg", "Productor en curso…");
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

async function submitPruebaForm() {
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

  currentScenarioLabel = "";
  if (isSimultaneo()) {
    if (consumerPaused) await consumo({ pausado: false });
    waitingManualConsumer = false;
  } else {
    if (!consumerPaused) await consumo({ pausado: true });
    waitingManualConsumer = true;
  }
  updateSepCallout();
  return lanzar({ ...body, ...carga.body });
}

$("f-prueba").addEventListener("submit", (ev) => {
  ev.preventDefault();
  submitPruebaForm();
});

// ---------- carga personalizada ----------

const STREAM_MAX_BYTES = 256 * 1024 * 1024;
const EVENTO_MINIMO = 190;
const CAUDAL_MAX = 16 * 1024 * 1024;

let tamanoExactoBytes = null;

function tamanoBytes() {
  if (tamanoExactoBytes !== null) return tamanoExactoBytes;
  const v = $("p-tamano").value.trim().replace(",", ".");
  if (!/^\d+(\.\d+)?$/.test(v)) return NaN;
  return Math.round(Number(v) * Number($("p-tamano-unidad").value));
}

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
  const topeTxt = tope < 10000 ? ` Con el tope de caudal (16 MiB/s), hasta ${num(tope)} ev/s.` : "";
  cap.textContent = `~${bytesText(tam)} por evento, ${bytesText(total)} en total.${topeTxt} ` +
    (total > STREAM_MAX_BYTES
      ? "Supera los 256 MiB del stream: si el consumo se atrasa, JetStream descarta los mensajes más viejos."
      : `El stream guarda unos ${num(Math.floor(STREAM_MAX_BYTES / tam))} eventos de este tamaño.`);
  resumen.title = cap.textContent;
}

$("p-tamano").addEventListener("input", () => { tamanoExactoBytes = null; });
for (const id of ["p-tamano", "p-datos", "p-eventos"]) $(id).addEventListener("input", updateCarga);

function updateRafagas() {
  const ev = intValue("p-raf-ev"), cada = intValue("p-raf-cada");
  if (ev > 0 && cada > 0) setBadge("p-rafagas-resumen", `${num(ev)} cada ${num(cada)} s`, "warn");
  else if ((ev > 0) !== (cada > 0)) setBadge("p-rafagas-resumen", "incompleta", "bad");
  else setBadge("p-rafagas-resumen", "no");
}
for (const id of ["p-raf-ev", "p-raf-cada"]) $(id).addEventListener("input", updateRafagas);

let tamanoMultPrev = Number($("p-tamano-unidad").value);
$("p-tamano-unidad").addEventListener("change", () => {
  const v = Number($("p-tamano").value.trim().replace(",", "."));
  const mult = Number($("p-tamano-unidad").value);
  if (tamanoExactoBytes === null && Number.isFinite(v)) {
    tamanoExactoBytes = Math.round(v * tamanoMultPrev);
  }
  if (tamanoExactoBytes !== null) {
    $("p-tamano").value = mult === 1
      ? String(tamanoExactoBytes)
      : String(+(tamanoExactoBytes / mult).toFixed(6));
  }
  tamanoMultPrev = mult;
  syncTamanoUnidad();
  updateCarga();
});

async function detenerPrueba() {
  const r = await api("POST", "/api/prueba/detener", undefined, 10000);
  if (!r.ok) {
    setMsg("p-msg", errorText(r), "bad");
  } else {
    setMsg("p-msg", "Productor detenido.", "ok");
    logEvent(currentTest ? "prueba detenida a mano" : "detención del productor solicitada", "warn");
    currentTest = null;
    updateComponents();
  }
  pollPrueba();
}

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
  if (!consumerPaused) waitingManualConsumer = false;
  setBadge("c-estado", consumoText(c), c.pausado ? "warn" : "ok");
  $("c-vel").value = c.velocidad;
  $("c-lote").value = c.lote;
  $("c-commit").checked = c.commit_lote;
  setMsg("c-msg", c.pausado ? "Consumo pausado." : `Consumiendo: ${consumoText(c)}.`, "ok");
  logEvent(describeConsumo(body), body.pausado === true ? "warn" : "accion");
  updateComponents();
  updateSepCallout();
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
  seen.falla = quitadas ? "" : r.data.modo;
  activeFaultMode = quitadas ? "" : r.data.modo;
  redBdCortada = activeFaultMode === "red_bd";
  updateComponents();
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

function resetProductor() {
  $("p-simultaneo").checked = false;
  $("p-eventos").value = "500";
  $("p-tasa").value = "100";
  $("p-dup").value = "0";
  $("p-sinack").value = "0";
  $("p-sinid").checked = false;
  $("p-raf-ev").value = "0";
  $("p-raf-cada").value = "0";
  $("p-rafagas").open = false;
  $("p-tamano-unidad").value = "1";
  $("p-tamano").value = "0";
  $("p-datos").value = "";
  $("p-carga").open = false;
  tamanoExactoBytes = null;
  tamanoMultPrev = 1;
  syncTamanoUnidad();
  updateCarga();
  updateRafagas();
  syncExecMode();
  setMsg("p-msg", "");
  saveForms();
  return true;
}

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
  const carga = cargaForm();
  if (carga.error) {
    setMsg("p-msg", carga.error, "bad");
    return false;
  }
  return lanzar({ ...p, ...carga.body });
}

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
  { n: "↺", nombre: "Restablecer", desc: "Reanuda el consumo sin límite, quita las fallas y limpia las configuraciones del productor.", reset: true,
    pasos: [resetProductor, () => consumo(normal), () => fallas("ninguno", 0)] },
];

let scenarioBusy = false;
async function runScenario(e) {
  if (scenarioBusy) return;
  scenarioBusy = true;
  currentScenarioLabel = e.reset ? "" : `Esc. ${e.n} · ${e.nombre}`;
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

const TABS = [
  ["tab-traza", "v-traza", "Cruza los últimos 10 mensajes publicados en NATS (EVENTS) con su estado real en PostgreSQL (events o events_rechazados) y muestra su latencia extremo a extremo."],
  ["tab-cola-ev", "v-cola-ev", "Últimos 10 eventos publicados en el stream EVENTS de NATS JetStream con su secuencia (seq), cabecera Nats-Msg-Id, subject, hora y estado de ack en pg-writer."],
  ["tab-filas", "v-filas", "Últimas 10 filas insertadas en la tabla events de PostgreSQL."],
  ["tab-rech", "v-rech", "Mensajes que no se guardarán nunca: inválidos (term) o que agotaron max_deliver. Pasa el ratón por una fila para ver el mensaje original."],
];
for (const [tab, view, tip] of TABS) {
  $(tab).addEventListener("click", () => {
    for (const [t, v] of TABS) {
      $(t).setAttribute("aria-selected", String(t === tab));
      $(v).hidden = v !== view;
    }
    $("tab-help").dataset.tip = tip;
  });
}

document.addEventListener("click", (ev) => {
  if (ev.target.closest(".help")) ev.preventDefault();
});

// ---------- formularios recordados ----------

const PERSIST = ["p-simultaneo", "p-eventos", "p-tasa", "p-dup", "p-sinid", "p-sinack", "p-raf-ev", "p-raf-cada",
                 "p-tamano-unidad", "p-tamano", "p-datos", "x-modo", "x-cant", "n-caida"];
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
  syncExecMode();
})();

// ---------- bucles de sondeo ----------

const loops = [];
function every(msInterval, fn) {
  let busy = false;
  const tick = async () => {
    if (busy || document.hidden) return;
    busy = true;
    try { await fn(); } finally { busy = false; }
  };
  loops.push(tick);
  tick();
  setInterval(tick, msInterval);
}

document.addEventListener("visibilitychange", () => {
  if (document.hidden) return;
  prevCola = null;
  prevMet = null;
  for (const tick of loops) tick();
});

renderRegistro();
renderHistory();
updateComponents();
every(1000, pollCola);
every(2000, pollConsumidor);
every(2000, pollColaEventos);
every(1000, pollPrueba);
every(2000, pollVerificacion);
every(2000, pollNats);
window.addEventListener("resize", drawCharts);
