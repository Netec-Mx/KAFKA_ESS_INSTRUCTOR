#!/usr/bin/env bash
# Código común de los scripts de ACT-01. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y, si no está definida, usa el del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
DATOS="${RAIZ}/datos"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
TOPIC="pagos-act01"
PARTICIONES=3
GRUPOS="contabilidad antifraude auditoria"
PAGOS="${DATOS}/act01-pagos.txt"
PAGOS_TARDE="${DATOS}/act01-pagos-tarde.txt"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*"; }
fallar() { echo "[ERROR] $*" >&2; exit 1; }

# Envoltorios de cli/ con el bootstrap ya puesto. En Git Bash, java escribe \r\n,
# por eso las salidas que se comparan pasan por sin_cr.
kt()  { "${CLI}/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kcg() { "${CLI}/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kgo() { "${CLI}/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kcp() { "${CLI}/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kcc() { "${CLI}/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
sin_cr() { tr -d '\r'; }

comprobar_entorno() {
  [ -f "$PAGOS" ] && [ -f "$PAGOS_TARDE" ] || fallar "Faltan los archivos de datos en datos/. Actualice el repositorio."
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$TOPIC"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }

# Suma de los offsets finales de todas las particiones, es decir, eventos del topic.
eventos_en_topic() {
  kgo --topic "$TOPIC" 2>/dev/null | sin_cr | awk -F: -v t="$TOPIC" '$1==t {s+=$3} END {print s+0}'
}

# Imprime "leidos lag" del grupo sobre el topic. Una partición sin offset cuenta como 0 leídos.
leidos_y_lag() {
  kcg --describe --group "$1" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}

# Cantidad de consumidores conectados al grupo.
miembros_activos() {
  kcg --describe --group "$1" --members 2>/dev/null | sin_cr | awk -v g="$1" '$1==g {n++} END {print n+0}'
}
