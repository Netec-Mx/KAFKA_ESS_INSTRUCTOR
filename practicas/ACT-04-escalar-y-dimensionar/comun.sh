#!/usr/bin/env bash
# Código común de los scripts de ACT-04. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y, si no está definida, usa el del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
# Rutas relativas a la raíz, porque .NET en Windows no entiende las rutas /c/... de Git Bash.
ACT_REL="practicas/$(basename "$ACT_DIR")"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
TOPIC="pagos-act04"
PARTICIONES=3
GRUPO="liquidacion-act04"
# Grupos de R8, uno por cada valor de auto.offset.reset.
GRUPO_EARLIEST="liquidacion-act04-earliest"
GRUPO_LATEST="liquidacion-act04-latest"
GRUPOS="$GRUPO $GRUPO_EARLIEST $GRUPO_LATEST"
MI_PRODUCTOR="${ACT_DIR}/mi-productor.json"
MI_CONSUMIDOR="${ACT_DIR}/mi-consumidor.json"
# Salida de los dos consumidores de R8. Es la evidencia de la comparación.
MI_EARLIEST="${ACT_DIR}/mi-earliest.txt"
MI_LATEST="${ACT_DIR}/mi-latest.txt"
PLANTILLAS="${ACT_DIR}/plantillas"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*"; }
fallar() { echo "[ERROR] $*" >&2; exit 1; }
. "${RAIZ}/bin/lib-procesos.sh"

# Envoltorios de cli/ con el bootstrap ya puesto. En Git Bash, java escribe \r\n,
# por eso las salidas que se comparan pasan por sin_cr.
kt()  { "${CLI}/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kcg() { "${CLI}/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kgo() { "${CLI}/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
sin_cr() { tr -d '\r'; }

comprobar_entorno() {
  [ -f "${PLANTILLAS}/productor.json" ] && [ -f "${PLANTILLAS}/consumidor.json" ] || fallar "Faltan las plantillas en ${ACT_REL}/plantillas. Actualice el repositorio."
  command -v dotnet >/dev/null 2>&1 || fallar "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$1"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }
particiones_de() { kt --describe --topic "$1" 2>/dev/null | sin_cr | grep -c "Partition: "; }

crear_topic() {
  n=0
  until kt --create --topic "$1" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -gt 5 ] && return 1
    sleep 1
  done
}

# Una línea "partición eventos" por partición, ordenada por partición.
fin_por_particion() {
  kgo --topic "$TOPIC" 2>/dev/null | sin_cr | awk -F: -v t="$TOPIC" '$1==t {print $2, $3}' | sort -n
}
eventos_en_topic() { fin_por_particion | awk '{s+=$2} END {print s+0}'; }
particiones_con_eventos() { fin_por_particion | awk '$2>0 {n++} END {print n+0}'; }

# Verdadero si el topic recibe pagos, es decir, si hay un productor corriendo.
topic_crece() {
  antes="$(eventos_en_topic)"; sleep 3
  [ "$(eventos_en_topic)" != "$antes" ]
}

# Imprime "leidos lag" del grupo sobre el topic. Una partición sin offset cuenta como 0 leídos.
leidos_y_lag() {
  kcg --describe --group "${1:-$GRUPO}" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}
lag() { set -- $(leidos_y_lag); echo "$2"; }

# Cantidad de consumidores conectados al grupo.
miembros_activos() {
  g="${1:-$GRUPO}"
  kcg --describe --group "$g" --members 2>/dev/null | sin_cr | awk -v g="$g" '$1==g {n++} END {print n+0}'
}

# Particiones asignadas a cada miembro, de menor a mayor, por ejemplo "1 2".
reparto_del_grupo() {
  kcg --describe --group "$GRUPO" --members 2>/dev/null | sin_cr | awk -v g="$GRUPO" '$1==g {print $5}' \
    | sort -n | awk '{printf "%s%s", (NR>1 ? " " : ""), $1} END {print ""}'
}

# Espera hasta que la función dé el valor pedido, como máximo $3 segundos.
esperar_valor() {
  funcion="$1"; valor="$2"; max="$3"; limite=$(( $(date +%s) + max ))
  until [ "$($funcion)" = "$valor" ]; do
    [ "$(date +%s)" -gt "$limite" ] && return 1
    sleep 1
  done
}

# Primer offset leído de cada partición en la salida de un consumidor, por ejemplo "0:0 1:0 2:0".
# En bytes, porque en Windows la tilde puede no venir en UTF-8.
primeros_offsets() {
  sin_cr < "$1" | LC_ALL=C sed -n 's/^.*\[OK\] partici[^=]*=\([0-9]*\) offset=\([0-9]*\) .*$/\1 \2/p' \
    | awk '!($1 in m) || $2<m[$1] {m[$1]=$2} END {for (p in m) print p ":" m[p]}' \
    | sort -n | awk '{printf "%s%s", (NR>1 ? " " : ""), $1} END {print ""}'
}
pagos_en() { LC_ALL=C grep -c '\[OK\] partici[^=]*=[0-9]* offset=' "$1"; }

# Compila las aplicaciones de la práctica en apps/. Se muestra la salida de dotnet solo si falla.
compilar() { bash "${RAIZ}/bin/compilar.sh" productor consumidor || exit 1; }

# Arranca una aplicación en segundo plano y deja su PID en PID_APP.
# $1 Productor o Consumidor, $2 archivo de salida, el resto son opciones.
arrancar() {
  tipo="$1"; archivo="$2"; shift 2
  nombre="$(echo "$tipo" | tr 'PC' 'pc')"
  en_fondo dotnet "apps/${nombre}/Pagos.${tipo}.dll" \
    --configuracion "${ACT_REL}/mi-${nombre}.json" "--Kafka:bootstrap.servers=${BOOTSTRAP}" "$@" > "$archivo" 2>&1
  imprime_en "$archivo"
}
