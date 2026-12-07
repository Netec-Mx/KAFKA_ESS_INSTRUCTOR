#!/usr/bin/env bash
# Prueba el curso entero desde cero. Baja y levanta el clúster kind "pagos", compila, corre
# preparar.sh y probar.sh de las seis prácticas y después los seis verificar.sh. Se detiene
# en el primer rojo. Al final muestra el resultado y el tiempo de cada fase y el pico de
# memoria medido mientras corrían las prácticas.
#   bash bin/corrida-completa.sh
# ATENCIÓN. Borra el clúster kind "pagos" con sus topics, eventos y offsets, y los archivos
# mi-*.json de las prácticas. No borra ningún otro clúster ni contenedor.
set -u

NODO="pagos-control-plane"
CADA=5
RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
# Sin código propio, una interrupción seguiría con la fase siguiente.
trap 'echo "[ERROR] Corrida interrumpida" >&2; exit 130' INT TERM
FASES="$TMP/fases.txt"
MUESTRAS="$TMP/muestras.txt"
: > "$FASES"; : > "$MUESTRAS"
resultado=0
inicio=$(date +%s)

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*"; }

# --- Memoria, en MB enteros ---

# Líneas "nombre KB" de cada proceso. El ps de Git Bash no informa memoria, por eso en
# Windows se usa tasklist, que viene con el sistema. Separa los miles según el idioma.
procesos() {
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) MSYS_NO_PATHCONV=1 tasklist.exe /FO CSV /NH 2>/dev/null | de_tasklist ;;
    *) ps -axo rss=,comm= | awk '{kb=$1; $1=""; sub(/^ /, ""); n=split($0, r, "/"); print r[n], kb}' ;;
  esac
}
de_tasklist() { tr -d '\r' | awk -F'","' '{n=$1; sub(/^"/, "", n); sub(/\.exe$/, "", n); gsub(/ /, "_", n); m=$5; gsub(/[^0-9]/, "", m); print n, m+0}'; }
memoria_nodo() {
  docker stats --no-stream --format '{{.MemUsage}}' "$NODO" 2>/dev/null | awk '
    { v=$1+0; u=$1; gsub(/[0-9.]/, "", u); f=(u=="GiB" ? 1024 : u=="KiB" ? 1/1024 : u=="B" ? 1/1048576 : 1); printf "%d", v*f+0.5 }'
}
# "java dotnet", la suma de los procesos de cada uno.
memoria_procesos() {
  procesos | awk '$1=="java" {j+=$2} $1=="dotnet" {d+=$2} END {printf "%d %d", j/1024+0.5, d/1024+0.5}'
}
# Una línea "fase nodo java dotnet" cada 5 s, hasta que se borra el archivo muestreando.
muestrear() {
  while [ -f "$TMP/muestreando" ] && kill -0 $$ 2>/dev/null; do
    t=$(date +%s)
    nodo="$(memoria_nodo)"
    echo "$(cat "$TMP/fase" 2>/dev/null) ${nodo:-0} $(memoria_procesos)" >> "$MUESTRAS"
    while [ $(( $(date +%s) - t )) -lt "$CADA" ] && [ -f "$TMP/muestreando" ]; do sleep 1; done
  done
}
parar_muestreo() {
  [ -f "$TMP/muestreando" ] || return 0
  rm -f "$TMP/muestreando"
  wait "$MUESTREO" 2>/dev/null
}
# $1 columna, $2 nombre
pico() {
  awk -v c="$1" -v n="$2" '$c>m {m=$c; f=$1} END {printf "  %-34s %6d MB   %s\n", n, m, f}' "$MUESTRAS"
}

# --- Fases ---

mostrar_tabla() {
  parar_muestreo
  echo
  echo "Fase                                     Resultado   Tiempo"
  while IFS='|' read -r nombre res seg; do printf '%-40s %-11s %4s s\n' "$nombre" "$res" "$seg"; done < "$FASES"
  echo
  if [ -s "$MUESTRAS" ]; then
    echo "Pico de memoria, $(grep -c . "$MUESTRAS") muestras, una cada ${CADA} s, y la práctica donde ocurrió"
    pico 2 "Nodo kind ${NODO}"
    pico 3 "Procesos java, sumados"
    pico 4 "Procesos dotnet, sumados"
    awk '{s=$2+$3+$4} s>m {m=s; f=$1} END {printf "  %-34s %6d MB   %s\n", "Los tres en la misma muestra", m, f}' "$MUESTRAS"
    sin="$(awk '$2==0 {n++} END {print n+0}' "$MUESTRAS")"
    [ "$sin" = "0" ] || info "${sin} muestras sin dato del nodo"
    echo
  fi
  total=$(( $(date +%s) - inicio ))
  if [ "$resultado" -eq 0 ]; then
    ok "Corrida completa en verde en ${total} s"
  else
    error "Corrida detenida en rojo en ${total} s"
  fi
}
# fase <nombre> <comando...>. Termina la corrida si el comando falla.
fase() {
  nombre="$1"; shift
  echo
  info "=== ${nombre}"
  t0=$(date +%s)
  if "$@"; then res=verde; else res=ROJO; resultado=1; fi
  echo "${nombre}|${res}|$(( $(date +%s) - t0 ))" >> "$FASES"
  [ "$res" = "verde" ] || { error "Falló ${nombre}. No se ejecutan las fases siguientes."; mostrar_tabla; exit 1; }
}
# El curso también se entrega sin Git. En ese caso no hay qué comprobar.
arbol_limpio() {
  if ! command -v git >/dev/null 2>&1 || ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    info "Sin Git o fuera de un repositorio, no se comprueba"
    return 0
  fi
  cambios="$(git status --porcelain)" || return 1
  [ -z "$cambios" ] && { ok "git status --porcelain vacío"; return 0; }
  echo "$cambios"
  error "El árbol tiene cambios"
  return 1
}

cd "$RAIZ" || exit 1
info "Se borrará el clúster kind pagos y se probará el curso desde cero"
info "Antes de empezar, procesos java y dotnet ya abiertos, $(memoria_procesos) MB"

fase "1 bin/bajar.sh"            bash bin/bajar.sh --si
fase "2 bin/levantar.sh"         bash bin/levantar.sh
fase "3 bin/herramientas.sh"     bash bin/herramientas.sh
fase "4 bin/compilar.sh"         bash bin/compilar.sh
fase "4 dotnet test"             dotnet test --solution src/Pagos.slnx

# dotnet test deja sus servidores abiertos. No son del curso y no se cuentan en la memoria.
dotnet build-server shutdown >/dev/null 2>&1

: > "$TMP/muestreando"
muestrear &
MUESTREO=$!
for n in 1 2 3 4 5 6; do
  a="$(echo practicas/ACT-0${n}-*)"
  echo "ACT-0${n}" > "$TMP/fase"
  fase "5 ACT-0${n} preparar.sh" bash "$a/preparar.sh"
  fase "5 ACT-0${n} probar.sh"   bash "$a/probar.sh"
done
parar_muestreo

for n in 1 2 3 4 5 6; do
  fase "6 ACT-0${n} verificar.sh" bash "$(echo practicas/ACT-0${n}-*)/verificar.sh"
done
fase "7 git status --porcelain"  arbol_limpio
mostrar_tabla
