"""Benchmark reproducible de la PoC contra el stack levantado (solo stdlib).

Uso:
    python3 bench/run.py              # completo (~4 min)
    python3 bench/run.py --rapido     # menos eventos y menos combinaciones (~1 min)
    python3 bench/run.py --eventos 50000 --sin-memoria
    python3 bench/run.py --rapido --tamano 8192 --datos '{"origen": "erp"}'

Mide dos cosas y escribe un informe en Markdown (y los datos en JSON) en
bench/resultados/AAAAMMDD-HHMMSS.{md,json}:

1. Drenado (rendimiento máximo del consumidor). Con el consumo pausado se
   publican N eventos sin pausa; al reanudar se mide cuánto tarda el
   consumidor en guardarlos, para cada combinación de COMMIT por mensaje o
   por lote y tamaño de lote. El ritmo sale de PostgreSQL (primera y última
   insertado_en de la prueba), no del sondeo. También queda la tasa máxima
   del productor (publicación síncrona, un PubAck por evento).
2. Latencia a tasa fija. Para cada tasa se publican ~10 s de eventos con el
   consumidor en su configuración por defecto, y se lee la latencia extremo a
   extremo de esa prueba en PostgreSQL (p50/p95/p99).

Cada prueba se verifica: todas sus filas deben estar en PostgreSQL. Si
`podman` está disponible, se toma además el pico de memoria de cada
contenedor durante todo el benchmark.

Con --tamano y --datos todas las pruebas usan esa carga personalizada (igual
que en la página): el informe añade el volumen en MiB/s.

Al terminar, el consumidor vuelve a la configuración que tenía y se quitan
las fallas.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

WEB = os.environ.get("POC_WEB", "http://127.0.0.1:8080")
ROOT = Path(__file__).resolve().parent
BUDGET_MB = 1074

COMPLETO = {
    "eventos": 20_000,
    "drenado": [(False, 10), (True, 10), (True, 50), (True, 100)],
    "tasas": [100, 500, 1000, 2000],
    "segundos": 10,
}
RAPIDO = {
    "eventos": 5_000,
    "drenado": [(False, 10), (True, 10), (True, 100)],
    "tasas": [100, 1000],
    "segundos": 5,
}


# ---------------------------------------------------------------- HTTP

def http(method: str, path: str, body=None, timeout: float = 10):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(WEB + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw, status = res.read(), res.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
        e.close()
    text = raw.decode("utf-8", "replace")
    try:
        return status, json.loads(text) if text else None
    except ValueError:
        return status, text


def ok(method: str, path: str, body=None, timeout: float = 10, expect=(200,)):
    status, data = http(method, path, body, timeout)
    if status not in expect:
        raise RuntimeError(f"{method} {path} -> {status}: {data}")
    return data


def wait_for(cond, timeout: float, step: float = 0.25, what: str = "condición"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = cond()
            if last:
                return last
        except (OSError, RuntimeError):
            pass
        time.sleep(step)
    raise RuntimeError(f"tiempo agotado ({timeout:.0f} s) esperando {what}; último valor: {last!r}")


def cola() -> dict:
    return ok("GET", "/api/cola")


def en_cola(q: dict) -> int:
    return q["num_pending"] + q["num_ack_pending"]


def esperar_cola_vacia(timeout: float = 300) -> None:
    zeros = [0]

    def vacia():
        zeros[0] = zeros[0] + 1 if en_cola(cola()) == 0 else 0
        return zeros[0] >= 2
    wait_for(vacia, timeout, step=0.3, what="la cola vacía")


CARGA: dict = {}  # tamano_bytes y datos, desde la línea de comandos


def lanzar(eventos: int, tasa: int) -> str:
    body = {"eventos": eventos, "tasa": tasa, "duplicar_cada": 0, "duplicar_sin_msgid": False, **CARGA}
    return ok("POST", "/api/prueba", body, expect=(201,))["id"]


def esperar_fin(test_id: str, timeout: float) -> dict:
    def fin():
        s = ok("GET", f"/api/prueba/{test_id}")
        return s if s["estado"] != "corriendo" else None
    return wait_for(fin, timeout, step=0.3, what=f"el fin de la prueba {test_id}")


def verificar(test_id: str, publicados: int, timeout: float = 60) -> dict:
    def completa():
        v = ok("GET", f"/api/verificacion/{test_id}", timeout=30)
        return v if v["en_pg"] >= publicados else None
    return wait_for(completa, timeout, step=0.5, what=f"{publicados} filas de la prueba en PostgreSQL")


def consumo(**body) -> dict:
    return ok("POST", "/api/consumo", body)


def iso(ts: str) -> float:
    return dt.datetime.fromisoformat(ts).timestamp()


# ---------------------------------------------------------------- memoria

_UNITS = {"": 1, "b": 1, "kb": 10**3, "mb": 10**6, "gb": 10**9,
          "kib": 2**10, "mib": 2**20, "gib": 2**30, "k": 10**3, "m": 10**6, "g": 10**9}


def parse_size(text: str) -> float:
    m = re.fullmatch(r"\s*([\d.]+)\s*([a-zA-Z]*)\s*", text)
    return float(m.group(1)) * _UNITS[m.group(2).lower()] if m else 0.0


class MemorySampler(threading.Thread):
    """Toma `podman stats` cada ~2 s y guarda el pico de cada servicio."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.peak: dict[str, float] = {}
        self.limit: dict[str, float] = {}
        self.samples = 0
        self._stop_event = threading.Event()

    def _names(self) -> dict[str, str]:
        out = subprocess.run(
            ["podman", "ps", "--format", '{{.Names}}\t{{index .Labels "io.podman.compose.service"}}'],
            capture_output=True, text=True, timeout=30, check=True).stdout
        return {n: s for n, s in (line.split("\t") for line in out.splitlines() if "\t" in line) if s}

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                names = self._names()
                out = subprocess.run(["podman", "stats", "--no-stream", "--format", "json", *names],
                                     capture_output=True, text=True, timeout=60, check=True).stdout
                for row in json.loads(out):
                    name = row.get("name") or row.get("Name")
                    used, _, limit = (row.get("mem_usage") or row.get("MemUsage") or "").partition("/")
                    svc = names.get(name, name)
                    self.peak[svc] = max(self.peak.get(svc, 0.0), parse_size(used))
                    self.limit[svc] = parse_size(limit)
                self.samples += 1
            except (OSError, subprocess.SubprocessError, ValueError):
                pass
            self._stop_event.wait(2)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=70)


# ---------------------------------------------------------------- mediciones

def drenado(eventos: int, commit_lote: bool, lote: int) -> dict:
    esperar_cola_vacia()
    consumo(pausado=True, velocidad=0, lote=lote, commit_lote=commit_lote)
    m0 = ok("GET", "/api/metricas")
    test_id = lanzar(eventos, 0)
    s = esperar_fin(test_id, timeout=eventos / 100 + 60)
    wait_for(lambda: en_cola(cola()) >= s["publicados"], 30, what="los eventos en la cola")
    t0 = time.monotonic()
    consumo(pausado=False)
    esperar_cola_vacia(timeout=eventos / 50 + 60)
    pared = time.monotonic() - t0
    v = verificar(test_id, s["publicados"])
    m1 = ok("GET", "/api/metricas")
    dur = max(1e-3, iso(v["ultima"]) - iso(v["primera"]))
    return {
        "commit_lote": commit_lote, "lote": lote, "eventos": s["publicados"],
        "en_pg": v["en_pg"], "perdidos": max(0, s["publicados"] - v["en_pg"]), "fallidos": s["fallidos"],
        "segundos_pg": round(dur, 3), "msg_s": round(v["en_pg"] / dur),
        "mib_s": round(v.get("bytes", 0) / dur / 2**20, 1), "tamano_medio": round(s["tamano_medio"]),
        "segundos_pared": round(pared, 2),
        "commits": m1["batch_commits"] - m0["batch_commits"],
        "productor_ev_s": round(s["tasa_real"]),
        "pub_ack_ms": s["lat_ack_ms"],
    }


def tasa_fija(tasa: int, segundos: int) -> dict:
    esperar_cola_vacia()
    eventos = tasa * segundos
    test_id = lanzar(eventos, tasa)
    s = esperar_fin(test_id, timeout=segundos * 3 + 60)
    esperar_cola_vacia(timeout=120)
    v = verificar(test_id, s["publicados"])
    return {
        "tasa": tasa, "eventos": s["publicados"], "en_pg": v["en_pg"],
        # Un PubAck fallido puede haber llegado igual: en_pg > publicados no es pérdida.
        "perdidos": max(0, s["publicados"] - v["en_pg"]), "fallidos": s["fallidos"], "productor_ev_s": round(s["tasa_real"]),
        "e2e_ms": v["lat_e2e_ms"], "pub_ack_ms": s["lat_ack_ms"],
        "tamano_medio": round(s["tamano_medio"]),
    }


# ---------------------------------------------------------------- informe

def entorno() -> dict:
    def run(*cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""
    cpu = ""
    try:
        cpu = next((line.split(":", 1)[1].strip() for line in
                    Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), "")
    except OSError:
        pass
    return {
        "fecha": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "host": f"{platform.system()} {platform.release()}",
        "cpu": f"{cpu} ({os.cpu_count()} hilos)" if cpu else f"{os.cpu_count()} hilos",
        "podman": run("podman", "--version"),
    }


def carga_texto(res: dict) -> str:
    c = res.get("carga") or {}
    tam = next((r["tamano_medio"] for r in res["drenado"] + res["tasas"]), None)
    parts = [f"{tam} bytes por evento" if tam else "mínima"]
    if c.get("tamano_bytes"):
        parts.append(f"tamano_bytes={c['tamano_bytes']}")
    if c.get("datos"):
        parts.append("datos propios: `" + json.dumps(c["datos"], ensure_ascii=False)[:80] + "`")
    return ", ".join(parts)


def f(v, nd=1) -> str:
    if v is None:
        return "–"
    s = f"{v:,.{nd}f}" if isinstance(v, float) else f"{v:,}"
    return s.replace(",", " ")


def markdown(res: dict) -> str:
    e = res["entorno"]
    out = [
        f"# Benchmark de la PoC ({res['modo']})",
        "",
        f"- Fecha: {e['fecha']}",
        f"- Máquina: {e['host']} · {e['cpu']}",
        f"- {e['podman']}",
        f"- Carga: {carga_texto(res)}",
        "",
        "## 1. Drenado: rendimiento máximo del consumidor",
        "",
        f"{f(res['drenado'][0]['eventos']) if res['drenado'] else 0} eventos en la cola con el consumo "
        "pausado; al reanudar se mide el ritmo de inserción en PostgreSQL.",
        "",
        "| COMMIT | Lote | msg/s | MiB/s | Tiempo (s) | COMMITs | Perdidos | Productor ev/s | PubAck p50 / p99 (ms) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in res["drenado"]:
        a = r["pub_ack_ms"]
        out.append(f"| {'por lote' if r['commit_lote'] else 'por mensaje'} | {r['lote']} | "
                   f"**{f(r['msg_s'])}** | {f(r['mib_s'])} | {f(r['segundos_pg'], 2)} | {f(r['commits'])} | "
                   f"{r['perdidos']} | {f(r['productor_ev_s'])} | {f(a['p50'], 2)} / {f(a['p99'], 2)} |")
    base = next((r for r in res["drenado"] if not r["commit_lote"]), None)
    mejor = max((r for r in res["drenado"] if r["commit_lote"]), key=lambda r: r["msg_s"], default=None)
    if base and mejor:
        out += ["", f"COMMIT por lote (lote {mejor['lote']}) frente a COMMIT por mensaje: "
                    f"**×{mejor['msg_s'] / max(1, base['msg_s']):.1f}**."]
    out += [
        "",
        "## 2. Latencia extremo a extremo a tasa fija",
        "",
        "Desde que el productor crea el evento hasta que la fila queda insertada (medida en PostgreSQL).",
        "",
        "| Tasa pedida | Tasa real del productor | Eventos | E2E p50 | E2E p95 | E2E p99 | PubAck fallidos | Perdidos |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in res["tasas"]:
        lat = r["e2e_ms"] or {}
        out.append(f"| {f(r['tasa'])} ev/s | {f(r['productor_ev_s'])} ev/s | {f(r['eventos'])} | "
                   f"{f(lat.get('p50'))} ms | {f(lat.get('p95'))} ms | {f(lat.get('p99'))} ms | "
                   f"{r['fallidos']} | {r['perdidos']} |")
    mem = res.get("memoria")
    if mem and mem["pico_mb"]:
        out += ["", "## 3. Memoria pico por contenedor", "",
                f"{mem['muestras']} lecturas de `podman stats` durante todo el benchmark.", "",
                "| Servicio | Pico (MB) | Límite (MB) | % del límite |", "|---|---:|---:|---:|"]
        for svc in sorted(mem["pico_mb"]):
            pico, lim = mem["pico_mb"][svc], mem["limite_mb"].get(svc, 0)
            pct = f"{100 * pico / lim:.0f} %" if lim else "–"
            out.append(f"| {svc} | {pico:.1f} | {lim:.1f} | {pct} |")
        base_svcs = [s for s in mem["pico_mb"] if s in
                     ("postgres", "nats", "producer", "consumer", "consumer-2", "web")]
        total = sum(mem["pico_mb"][s] for s in base_svcs)
        out += ["", f"Suma de picos del stack base: **{total:.1f} MB** (presupuesto {BUDGET_MB} MB)."]
    out += ["", f"Todas las pruebas verificadas en PostgreSQL: **{'sí' if res['sin_perdidas'] else 'NO'}**.", ""]
    return "\n".join(out)


# ---------------------------------------------------------------- main

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rapido", action="store_true", help="menos eventos y combinaciones (~1 min)")
    ap.add_argument("--eventos", type=int, help="eventos por prueba de drenado")
    ap.add_argument("--sin-memoria", action="store_true", help="no muestrear podman stats")
    ap.add_argument("--salida", type=Path, default=ROOT / "resultados", help="carpeta del informe")
    ap.add_argument("--tamano", type=int, default=0, help="bytes por evento (0 = mínimo, máx. 16384)")
    ap.add_argument("--datos", help="objeto JSON propio que viaja en cada evento")
    args = ap.parse_args()

    if not 0 <= args.tamano <= 16384:
        ap.error("--tamano debe estar entre 0 y 16384")
    if args.tamano:
        CARGA["tamano_bytes"] = args.tamano
    if args.datos:
        try:
            CARGA["datos"] = json.loads(args.datos)
        except ValueError as e:
            ap.error(f"--datos no es JSON válido: {e}")
        if not isinstance(CARGA["datos"], dict):
            ap.error("--datos debe ser un objeto JSON")

    plan = dict(RAPIDO if args.rapido else COMPLETO)
    if args.eventos is not None:
        if not 100 <= args.eventos <= 1_000_000:
            ap.error("--eventos debe estar entre 100 y 1 000 000")
        plan["eventos"] = args.eventos

    # El drenado acumula todos los eventos con el consumo pausado: deben caber
    # en el stream (MaxBytes 256 MiB, DiscardOld) o JetStream descartaría los
    # más viejos antes de consumirlos. Se deja un 20 % de margen.
    tam = max(CARGA.get("tamano_bytes", 0), 200 + len(json.dumps(CARGA.get("datos", ""))))
    tope = int(0.8 * 256 * 2**20 / tam)
    if plan["eventos"] > tope:
        print(f"drenado: {plan['eventos']} eventos de ~{tam} bytes no caben en el stream; "
              f"se usan {tope}", file=sys.stderr)
        plan["eventos"] = tope

    try:
        estado0 = ok("GET", "/api/metricas", timeout=5)
    except (OSError, RuntimeError) as e:
        print(f"{WEB} no responde ({e}). Levanta el stack: podman-compose up -d --build", file=sys.stderr)
        return 2

    sampler = None
    if not args.sin_memoria:
        try:
            subprocess.run(["podman", "--version"], capture_output=True, check=True, timeout=10)
            sampler = MemorySampler()
            sampler.start()
        except (OSError, subprocess.SubprocessError):
            print("podman no disponible: se omite la memoria", file=sys.stderr)

    res = {"modo": "rápido" if args.rapido else "completo", "entorno": entorno(),
           "plan": plan, "carga": dict(CARGA), "drenado": [], "tasas": []}
    try:
        http("POST", "/api/prueba/detener", timeout=15)
        ok("POST", "/api/fallas", {"modo": "ninguno", "cantidad": 0})
        consumo(pausado=False, velocidad=0)
        for commit_lote, lote in plan["drenado"]:
            modo = "por lote" if commit_lote else "por mensaje"
            print(f"drenado: COMMIT {modo}, lote {lote}, {plan['eventos']} eventos…", flush=True)
            r = drenado(plan["eventos"], commit_lote, lote)
            print(f"  {r['msg_s']} msg/s ({r['segundos_pg']} s, {r['commits']} COMMITs de lote, "
                  f"productor {r['productor_ev_s']} ev/s)", flush=True)
            res["drenado"].append(r)
        consumo(pausado=False, velocidad=0, lote=estado0["lote"], commit_lote=estado0["commit_lote"])
        for tasa in plan["tasas"]:
            print(f"tasa fija: {tasa} ev/s durante {plan['segundos']} s…", flush=True)
            r = tasa_fija(tasa, plan["segundos"])
            lat = r["e2e_ms"] or {}
            print(f"  productor {r['productor_ev_s']} ev/s · E2E p50 {lat.get('p50', 0):.1f} ms, "
                  f"p99 {lat.get('p99', 0):.1f} ms", flush=True)
            res["tasas"].append(r)
    finally:
        if sampler:
            sampler.stop()
            res["memoria"] = {"muestras": sampler.samples,
                              "pico_mb": {k: round(v / 1e6, 1) for k, v in sampler.peak.items()},
                              "limite_mb": {k: round(v / 1e6, 1) for k, v in sampler.limit.items()}}
        try:
            consumo(pausado=estado0["pausado"], velocidad=estado0["velocidad"],
                    lote=estado0["lote"], commit_lote=estado0["commit_lote"])
            ok("POST", "/api/fallas", {"modo": "ninguno", "cantidad": 0})
        except (OSError, RuntimeError) as e:
            print(f"no se pudo restaurar el consumidor: {e}", file=sys.stderr)

    res["sin_perdidas"] = all(r["perdidos"] == 0 for r in res["drenado"] + res["tasas"])
    args.salida.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    md = markdown(res)
    (args.salida / f"{stamp}.md").write_text(md, encoding="utf-8")
    (args.salida / f"{stamp}.json").write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print("\n" + md)
    print(f"Informe: {args.salida / (stamp + '.md')}")
    return 0 if res["sin_perdidas"] else 1


if __name__ == "__main__":
    sys.exit(main())
