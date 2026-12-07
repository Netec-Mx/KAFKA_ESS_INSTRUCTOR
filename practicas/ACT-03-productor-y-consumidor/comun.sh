#!/usr/bin/env bash
# Código común de los scripts de ACT-03. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y, si no está definida, usa el del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
# Rutas relativas a la raíz, porque .NET en Windows no entiende las rutas /c/... de Git Bash.
ACT_REL="practicas/$(basename "$ACT_DIR")"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
TOPIC="pagos-act03"
# Topic de R8, para que sus pagos no se mezclen con los 9 de pagos-act03.
TOPIC_ACKS="pagos-act03-acks"
PARTICIONES=3
GRUPO="procesador-pagos"
# Grupo de la lectura de R4. No confirma offsets, así que la lectura se puede repetir.
GRUPO_LECTURA="lectura-act03"
SEPARADOR="|"
ESPERADOS=9
# Partición que la CLI asigna a cada cuenta con 3 particiones, y pagos de cada una.
MAPA_CLI="CTA-1001:1:3 CTA-1002:0:3 CTA-1010:2:3"
MI_PRODUCTOR="${ACT_DIR}/mi-productor.json"
MI_CONSUMIDOR="${ACT_DIR}/mi-consumidor.json"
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
kcp() { "${CLI}/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
kcc() { "${CLI}/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
sin_cr() { tr -d '\r'; }

comprobar_entorno() {
  [ -f "${PLANTILLAS}/productor.json" ] && [ -f "${PLANTILLAS}/consumidor.json" ] || fallar "Faltan las plantillas en ${ACT_REL}/plantillas. Actualice el repositorio."
  command -v dotnet >/dev/null 2>&1 || fallar "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$1"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }
particiones_de() { kt --describe --topic "$1" 2>/dev/null | sin_cr | grep -c "Partition: "; }

borrar_topic() {
  kt --delete --topic "$1" >/dev/null 2>&1 || fallar "No se pudo borrar el topic $1."
  n=0
  while topic_existe "$1"; do
    n=$((n + 1))
    [ "$n" -gt 30 ] && fallar "El topic $1 sigue existiendo después de 30 s. Repita en un momento."
    sleep 1
  done
}

# Crea un topic que acaba de borrarse. El broker puede tardar un momento en soltar el nombre.
crear_topic() {
  n=0
  until kt --create --topic "$1" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -gt 5 ] && return 1
    sleep 1
  done
}

# Una línea "partición eventos" por partición, ordenada por partición.
fin_por_particion() {
  kgo --topic "$1" 2>/dev/null | sin_cr | awk -F: -v t="$1" '$1==t {print $2, $3}' | sort -n
}
eventos_en_topic() { fin_por_particion "$1" | awk '{s+=$2} END {print s+0}'; }

# Reparto de las claves en el topic, por ejemplo "CTA-1001:1:3 CTA-1002:0:3".
# Cada palabra es cuenta, partición y pagos. Lee partición por partición y sin grupo,
# así que no deja offsets.
reparto_de_claves() {
  fin_por_particion "$1" | while read -r p n; do
    [ "$n" -gt 0 ] || continue
    kcc --topic "$1" --partition "$p" --offset earliest --max-messages "$n" --timeout-ms 20000 \
      --formatter-property print.key=true 2>/dev/null | sin_cr | awk -F'\t' -v p="$p" '{print $1 ":" p}'
  done | sort | uniq -c | awk '{printf "%s%s:%s", (NR>1 ? " " : ""), $2, $1} END {print ""}'
}

# Imprime "leidos lag" del grupo sobre pagos-act03. Una partición sin offset cuenta como 0 leídos.
leidos_y_lag() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}

# Cantidad de consumidores conectados al grupo. Sin argumento, procesador-pagos.
miembros_activos() {
  g="${1:-$GRUPO}"
  kcg --describe --group "$g" --members 2>/dev/null | sin_cr | awk -v g="$g" '$1==g {n++} END {print n+0}'
}

# Valor de una propiedad de texto en un JSON, sin depender de jq. Vacío si no está.
valor_json() {
  tr -d ' \t\r\n' < "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p"
}

# Compila las aplicaciones de la práctica en apps/. Se muestra la salida de dotnet solo si falla.
compilar() { bash "${RAIZ}/bin/compilar.sh" productor consumidor || exit 1; }

# Las aplicaciones .NET, igual que las ejecuta el alumno desde la raíz del repo.
productor() { ( cd "$RAIZ" && dotnet apps/productor/Pagos.Productor.dll --configuracion "${ACT_REL}/mi-productor.json" "$@" ); }

# Deja al consumidor .NET procesar $1 pagos en segundo plano y lo detiene. Salida en $2.
# Espera la confirmación automática antes de detenerlo, para no depender de cómo muere
# el proceso.
consumir_y_detener() {
  en_fondo dotnet apps/consumidor/Pagos.Consumidor.dll \
    --configuracion "${ACT_REL}/mi-consumidor.json" "--Kafka:bootstrap.servers=${BOOTSTRAP}" > "$2" 2>&1
  imprime_en "$2"
  n=0
  until [ "$(LC_ALL=C grep -c '^\[OK\] partici[^=]*=' "$2")" -ge "$1" ] && [ "$(leidos_y_lag)" = "$1 0" ]; do
    n=$((n + 1)); [ "$n" -gt 30 ] && break
    sleep 1
  done
  detener "$PID_APP"
}
