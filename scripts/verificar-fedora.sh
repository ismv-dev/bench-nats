#!/usr/bin/env bash
# Verifica en Fedora (o cualquier Linux con podman) lo que la PoC da por
# supuesto y no se puede comprobar en WSL2: SELinux, podman rootless, cgroups
# v2 con el controlador de memoria delegado, etiquetas :Z y límites aplicados.
#
# Uso:  scripts/verificar-fedora.sh           # antes y después de levantar el stack
#       scripts/verificar-fedora.sh --stack   # además exige el stack levantado
#
# No necesita root. Si `ausearch` está disponible con sudo sin contraseña,
# también busca denegaciones AVC recientes de los contenedores.
# Sale con 1 si alguna comprobación obligatoria falla.

set -u
cd "$(dirname "$0")/.." || exit 2

EXIGIR_STACK=0
[ "${1:-}" = "--stack" ] && EXIGIR_STACK=1

fallos=0
avisos=0
ok()    { printf '  \033[32m✔\033[0m %s\n' "$1"; }
falla() { printf '  \033[31m✘\033[0m %s\n' "$1"; fallos=$((fallos + 1)); }
aviso() { printf '  \033[33m!\033[0m %s\n' "$1"; avisos=$((avisos + 1)); }
titulo() { printf '\n\033[1m%s\033[0m\n' "$1"; }

titulo "Sistema"
if [ -r /etc/os-release ]; then
  . /etc/os-release
  if [ "${ID:-}" = "fedora" ]; then ok "Fedora ${VERSION_ID:-?}"; else aviso "no es Fedora (${PRETTY_NAME:-desconocido}): algunas comprobaciones pueden no aplicar"; fi
else
  aviso "sin /etc/os-release"
fi
if grep -qi microsoft /proc/version 2>/dev/null; then
  aviso "WSL detectado: SELinux no está disponible; los resultados de SELinux no son representativos"
fi

titulo "SELinux"
if command -v getenforce >/dev/null 2>&1; then
  modo=$(getenforce)
  case "$modo" in
    Enforcing) ok "SELinux en modo Enforcing" ;;
    Permissive) aviso "SELinux en modo Permissive: las etiquetas :Z no se ponen a prueba" ;;
    *) falla "SELinux $modo: la PoC espera Enforcing en Fedora" ;;
  esac
else
  aviso "getenforce no existe (SELinux no instalado)"
fi

titulo "podman"
if ! command -v podman >/dev/null 2>&1; then
  falla "podman no está instalado (sudo dnf install -y podman podman-compose)"
  echo; echo "Resultado: $fallos falla(s), $avisos aviso(s)"; exit 1
fi
ok "$(podman --version)"
if command -v podman-compose >/dev/null 2>&1; then
  v=$(podman-compose version 2>/dev/null | grep -m1 'podman-compose')
  ok "podman-compose ${v##* }"
else
  falla "podman-compose no está instalado"
fi
[ "$(podman info --format '{{.Host.Security.Rootless}}' 2>/dev/null)" = "true" ] \
  && ok "podman rootless" || falla "podman no corre en modo rootless"
cg=$(podman info --format '{{.Host.CgroupsVersion}}' 2>/dev/null)
[ "$cg" = "v2" ] && ok "cgroups v2" || falla "cgroups $cg: mem_limit requiere cgroups v2"
ctl="/sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/cgroup.controllers"
if [ -r "$ctl" ]; then
  grep -qw memory "$ctl" && ok "controlador de memoria delegado al usuario" \
    || falla "el controlador memory no está delegado al usuario: mem_limit se ignoraría"
else
  aviso "no se pudo leer $ctl"
fi
if [ "$(podman info --format '{{.Host.CgroupManager}}' 2>/dev/null)" = "systemd" ]; then
  ok "cgroup manager systemd (los healthchecks usan temporizadores de systemd)"
else
  aviso "cgroup manager no es systemd: los healthchecks podrían no ejecutarse solos y web no arrancaría (depends_on service_healthy)"
fi

titulo "Puertos (solo 127.0.0.1)"
for p in 8080 8091 8090; do
  if command -v ss >/dev/null 2>&1; then
    linea=$(ss -ltnH "sport = :$p" 2>/dev/null)
    if [ -z "$linea" ]; then ok "$p libre (el stack no está levantado)"
    elif echo "$linea" | grep -q "127.0.0.1:$p"; then ok "$p escucha solo en 127.0.0.1"
    else falla "$p escucha fuera de 127.0.0.1: $linea"; fi
  fi
done

titulo "Configuración estática"
if python3 -m unittest tests.test_compose_budget >/dev/null 2>&1; then
  ok "tests/test_compose_budget.py (presupuesto, puertos, healthchecks, esquema)"
else
  falla "tests/test_compose_budget.py falla: python3 -m unittest tests.test_compose_budget -v"
fi

titulo "Stack levantado"
web=$(podman ps --filter label=io.podman.compose.service=web --format '{{.Names}}' | head -1)
if [ -z "$web" ]; then
  if [ "$EXIGIR_STACK" = 1 ]; then falla "el stack no está levantado (podman-compose up -d --build)"
  else aviso "el stack no está levantado: se omiten las comprobaciones de contenedores"; fi
else
  declare -A esperado=([postgres]=128 [nats]=64 [consumer]=80 [producer]=32 [web]=16)
  if podman ps --format '{{.Names}}' | grep -q 'consumer-2'; then esperado[consumer]=64; esperado[consumer-2]=64; fi
  for svc in "${!esperado[@]}"; do
    c=$(podman ps --filter "label=io.podman.compose.service=$svc" --format '{{.Names}}' | head -1)
    if [ -z "$c" ]; then falla "$svc no está corriendo"; continue; fi
    mem=$(podman inspect --format '{{.HostConfig.Memory}}' "$c")
    [ "$mem" = "$((esperado[$svc] * 1048576))" ] && ok "$svc: mem_limit ${esperado[$svc]} MiB aplicado" \
      || falla "$svc: mem_limit $mem bytes (se esperaba ${esperado[$svc]} MiB)"
    health=$(podman inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$c")
    [ -n "$health" ] && { [ "$health" = "healthy" ] && ok "$svc: healthy" || falla "$svc: healthcheck $health"; }
  done

  # Etiquetas SELinux: con :Z los archivos montados quedan como container_file_t
  # con categorías MCS propias del contenedor.
  if command -v getenforce >/dev/null 2>&1 && [ "$(getenforce)" != "Disabled" ]; then
    for f in infra/nats.conf infra/init.sql web/index.html; do
      ctx=$(stat -c %C "$f" 2>/dev/null)
      echo "$ctx" | grep -q container_file_t && ok "$f etiquetado ($ctx)" \
        || falla "$f sin etiqueta container_file_t ($ctx): revisa el :Z del montaje"
    done
    if podman exec "$web" cat /etc/nginx/poc/index.html >/dev/null 2>&1; then
      ok "web lee su montaje con SELinux activo"
    else
      falla "web no puede leer /etc/nginx/poc (¿denegación SELinux?)"
    fi
    if command -v ausearch >/dev/null 2>&1 && sudo -n true 2>/dev/null; then
      avc=$(sudo -n ausearch -m AVC -ts recent 2>/dev/null | grep -c 'container_t' || true)
      [ "$avc" = 0 ] && ok "sin denegaciones AVC recientes de contenedores" \
        || falla "$avc denegaciones AVC recientes de contenedores (sudo ausearch -m AVC -ts recent)"
    else
      aviso "sin sudo -n para ausearch: revisa a mano con 'sudo ausearch -m AVC -ts recent'"
    fi
  fi

  if curl -fsS --max-time 3 http://127.0.0.1:8080/api/cola >/dev/null 2>&1; then
    ok "la página y la API responden en http://127.0.0.1:8080"
  else
    falla "http://127.0.0.1:8080/api/cola no responde"
  fi
fi

echo
if [ "$fallos" -eq 0 ]; then
  printf '\033[32mResultado: sin fallas\033[0m (%d aviso(s))\n' "$avisos"
else
  printf '\033[31mResultado: %d falla(s)\033[0m, %d aviso(s)\n' "$fallos" "$avisos"
fi
[ "$fallos" -eq 0 ]
