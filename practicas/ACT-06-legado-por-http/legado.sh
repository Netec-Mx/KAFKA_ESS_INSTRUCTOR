#!/usr/bin/env bash
# Sistema legado simulado. Solo sabe hacer llamadas HTTP, así que publica por el HTTP Bridge.
# Usa bash y curl, y nada más.
# Uso, desde la raíz del repo
#   bash practicas/ACT-06-legado-por-http/legado.sh pagos-act06
# Lee datos/act06-legado.txt, una línea por pago con clave, separador y JSON del pago.
set -u

BRIDGE="${BRIDGE_URL:-http://127.0.0.1:32180}"
FORMATO="application/vnd.kafka.text.v2+json"
SEPARADOR="|"
ARCHIVO="$(cd "$(dirname "$0")/../.." && pwd)/datos/act06-legado.txt"

fallar() { echo "[ERROR] $*" >&2; exit 1; }

# Deja en ESCAPADO el texto $1 listo para ir dentro de comillas en un JSON. Antepone una
# barra invertida a cada comilla y a cada barra invertida.
escapar() {
  ESCAPADO=""
  resto="$1"
  while [ -n "$resto" ]; do
    antes="${resto%%[\"\\]*}"
    ESCAPADO="${ESCAPADO}${antes}"
    resto="${resto#"$antes"}"
    if [ -n "$resto" ]; then
      ESCAPADO="${ESCAPADO}\\${resto:0:1}"
      resto="${resto:1}"
    fi
  done
}

[ $# -eq 1 ] && [ -n "$1" ] || fallar "Indique el topic. Por ejemplo, bash practicas/ACT-06-legado-por-http/legado.sh pagos-act06"
TOPIC="$1"
[ -f "$ARCHIVO" ] || fallar "Falta el archivo act06-legado.txt en datos/. Actualice el repositorio."
command -v curl >/dev/null 2>&1 || fallar "No se encontró curl."

# Deja en CAUSA el código y el mensaje del cuerpo $1. Si no los trae, el cuerpo tal cual.
CON_CODIGO='"error_code":([0-9]+)'
CON_MENSAJE='"message":"(([^"\\]|\\.)*)"'
leer_causa() {
  CAUSA="Cuerpo ${1:-vacío}"
  if [[ "$1" =~ $CON_CODIGO ]]; then
    causa_codigo="${BASH_REMATCH[1]}"
    [[ "$1" =~ $CON_MENSAJE ]] && CAUSA="Código ${causa_codigo}, ${BASH_REMATCH[1]%.}"
  fi
}

ENTREGA='"partition":([0-9]+).*"offset":([0-9]+)'
publicados=0
while IFS= read -r linea || [ -n "$linea" ]; do
  linea="${linea%$'\r'}"
  [ -n "$linea" ] || continue
  clave="${linea%%"$SEPARADOR"*}"
  escapar "$clave"; clave_json="$ESCAPADO"
  escapar "${linea#*"$SEPARADOR"}"; valor_json="$ESCAPADO"

  respuesta="$(curl -s -S --max-time 15 -w '\n%{http_code}' -X POST "${BRIDGE}/topics/${TOPIC}" \
    -H "Content-Type: ${FORMATO}" \
    -d "{\"records\":[{\"key\":\"${clave_json}\",\"value\":\"${valor_json}\"}]}" 2>&1 < /dev/null)" \
    || fallar "El Bridge no responde en ${BRIDGE}. ${respuesta%%$'\n'*}. Pagos publicados antes del error, ${publicados}."
  codigo="${respuesta##*$'\n'}"
  cuerpo="${respuesta%$'\n'*}"

  # El Bridge puede responder 200 y traer error_code en lugar de partition y offset.
  if [ "$codigo" = "200" ] && [[ "$cuerpo" =~ $ENTREGA ]]; then
    echo "[OK] ${clave} partición=${BASH_REMATCH[1]} offset=${BASH_REMATCH[2]}"
    publicados=$((publicados + 1))
  else
    leer_causa "$cuerpo"
    fallar "El Bridge responde con error al pago de ${clave}. HTTP ${codigo}. ${CAUSA}. Pagos publicados antes del error, ${publicados}."
  fi
done < "$ARCHIVO"

echo "[OK] ${publicados} pagos publicados en ${TOPIC} por ${BRIDGE}"
