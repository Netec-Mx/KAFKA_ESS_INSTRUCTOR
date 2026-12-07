#!/usr/bin/env bash
# Código común de los scripts de ACT-02. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y, si no está definida, usa el del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
DATOS="${RAIZ}/datos"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
TOPIC="pagos-act02"
TOPIC_SC="pagos-act02-sin-clave"
PARTICIONES=3
GRUPO="liquidacion"
# Grupo de las lecturas de R2 y R3. No confirma offsets, así que la lectura se puede repetir.
GRUPO_LECTURA="lectura-act02"
SEPARADOR="|"
CON_CLAVE="${DATOS}/act02-con-clave.txt"
CON_CLAVE_DURANTE="${DATOS}/act02-durante-r5.txt"
CON_CLAVE_TARDE="${DATOS}/act02-con-clave-tarde.txt"
SIN_CLAVE="${DATOS}/act02-sin-clave.txt"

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

# Publica un archivo con líneas clave|valor.
publicar_con_clave() {
  kcp --topic "$TOPIC" --reader-property parse.key=true --reader-property "key.separator=${SEPARADOR}" < "$1"
}

comprobar_entorno() {
  for f in "$CON_CLAVE" "$CON_CLAVE_DURANTE" "$CON_CLAVE_TARDE" "$SIN_CLAVE"; do
    [ -f "$f" ] || fallar "Falta el archivo $(basename "$f") en datos/. Actualice el repositorio."
  done
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$1"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }
particiones_de() { kt --describe --topic "$1" 2>/dev/null | sin_cr | grep -c "Partition: "; }

# Una línea "partición eventos" por partición, ordenada por partición.
fin_por_particion() {
  kgo --topic "$1" 2>/dev/null | sin_cr | awk -F: -v t="$1" '$1==t {print $2, $3}' | sort -n
}
eventos_en_topic() { fin_por_particion "$1" | awk '{s+=$2} END {print s+0}'; }
particiones_con_eventos() { fin_por_particion "$1" | awk '$2>0 {n++} END {print n+0}'; }

# Lee todo el topic, partición por partición y sin grupo, así que no deja offsets.
# Imprime "partición<TAB>clave<TAB>valor" en orden de offset dentro de cada partición.
leer_topic() {
  fin_por_particion "$1" | while read -r p n; do
    [ "$n" -gt 0 ] || continue
    kcc --topic "$1" --partition "$p" --offset earliest --max-messages "$n" --timeout-ms 20000 \
      --formatter-property print.key=true 2>/dev/null | sin_cr | awk -v p="$p" '{print p "\t" $0}'
  done
}

# Borra un topic y espera a que desaparezca.
borrar_topic() {
  kt --delete --topic "$1" >/dev/null 2>&1 || fallar "No se pudo borrar el topic $1."
  n=0
  while topic_existe "$1"; do
    n=$((n + 1))
    [ "$n" -gt 30 ] && fallar "El topic $1 sigue existiendo después de 30 s. Repita en un momento."
    sleep 1
  done
}

# Resumen por cuenta de la salida de leer_topic.
# "cuenta particiones secuencias claves", por ejemplo "CTA-1001 1 1,2,3 ok".
resumen_por_cuenta() {
  awk -F'\t' '
    {
      c = ""; s = ""
      if (match($3, /"cuenta":"[^"]*"/)) c = substr($3, RSTART + 10, RLENGTH - 11)
      if (match($3, /"secuencia":[0-9]+/)) s = substr($3, RSTART + 12, RLENGTH - 12)
      if (c == "") next
      if (!(c in vistas)) { orden[++n] = c; vistas[c] = 1 }
      if (!((c, $1) in part)) { part[c, $1] = 1; np[c]++ }
      sec[c] = (c in sec) ? sec[c] "," s : s
      if ($2 != c) malas[c] = 1
    }
    END { for (i = 1; i <= n; i++) { c = orden[i]; print c, np[c], sec[c], ((c in malas) ? "mal" : "ok") } }
  ' | sort
}

# Resumen esperado a partir de los archivos de datos, con una sola partición por cuenta.
resumen_esperado() {
  cat "$@" | sin_cr | awk -F"$SEPARADOR" '
    { n[$1]++; sec[$1] = (n[$1] == 1) ? n[$1] : sec[$1] "," n[$1] }
    END { for (c in n) print c, 1, sec[c], "ok" }
  ' | sort
}

# Tramos seguidos de una misma partición en el orden del archivo sin clave.
# Es la misma línea que copia el alumno en R3, con el bootstrap de la variable.
contar_tramos() {
  kcc --topic "$TOPIC_SC" --group "$GRUPO_LECTURA" --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --timeout-ms 10000 2>/dev/null | sed -n 's/^Partition:\([0-9]*\).*"orden":\([0-9]*\).*/\2 \1/p' | sort -n | awk 'NR==1 || $2!=p {if (NR>1) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"; p=$2; d=$1} {h=$1} END {if (NR) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"}'
}

# Imprime "leidos lag" del grupo sobre pagos-act02. Una partición sin offset cuenta como 0 leídos.
leidos_y_lag() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}

# Lag de cada partición, por ejemplo "0:2 1:4 2:0".
lag_por_particion() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { print $3, ($6=="-" ? $5 : $6) }' | sort -n | awk '{printf "%s%s:%s", (NR>1 ? " " : ""), $1, $2} END {print ""}'
}

# Cantidad de consumidores conectados al grupo. Sin argumento, liquidacion.
miembros_activos() {
  g="${1:-$GRUPO}"
  kcg --describe --group "$g" --members 2>/dev/null | sin_cr | awk -v g="$g" '$1==g {n++} END {print n+0}'
}

# Particiones asignadas a cada miembro, de menor a mayor, por ejemplo "0 1 1 1".
reparto_del_grupo() {
  kcg --describe --group "$GRUPO" --members 2>/dev/null | sin_cr | awk -v g="$GRUPO" '$1==g {print $5}' \
    | sort -n | awk '{printf "%s%s", (NR>1 ? " " : ""), $1} END {print ""}'
}
