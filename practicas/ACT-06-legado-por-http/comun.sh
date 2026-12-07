#!/usr/bin/env bash
# Código común de los scripts de ACT-06. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y el Bridge de BRIDGE_URL. Si no están definidas,
# usa los del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
# Rutas relativas a la raíz, porque .NET en Windows no entiende las rutas /c/... de Git Bash.
ACT_REL="practicas/$(basename "$ACT_DIR")"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
BRIDGE="${BRIDGE_URL:-http://127.0.0.1:32180}"
TOPIC="pagos-act06"
TOPIC_ERRORES="pagos-act06-errores"
# Topic de R2 y R3, para que el pago de prueba no llegue al consumidor de saldos.
TOPIC_PRUEBA="pagos-act06-prueba"
TOPICS="$TOPIC $TOPIC_ERRORES $TOPIC_PRUEBA"
PARTICIONES=3
GRUPO="saldos-act06"
# Grupo de la lectura de R5. No confirma offsets, así que la lectura se puede repetir.
GRUPO_LECTURA="lectura-act06"
GRUPOS="$GRUPO $GRUPO_LECTURA"
CUENTA_PRUEBA="CTA-1001"
FORMATO_TEXT="application/vnd.kafka.text.v2+json"
FORMATO_JSON="application/vnd.kafka.json.v2+json"
LEGADO="${RAIZ}/datos/act06-legado.txt"
# Los 9 pagos del productor .NET con la semilla de la plantilla, "id cuenta monto".
NET="${RAIZ}/datos/act06-productor.txt"
PLANTILLAS="${ACT_DIR}/plantillas"
MI_PRODUCTOR="${ACT_DIR}/mi-productor.json"
MI_CONSUMIDOR="${ACT_DIR}/mi-consumidor.json"
MI_SALDOS="${ACT_DIR}/mi-saldos.json"
# El consumidor es el de ACT-05, con sus dos puntos completos. Aquí solo se lee.
ACT05_REL="practicas/ACT-05-fallas-sin-perder-pagos"
PROCESADOR="${RAIZ}/${ACT05_REL}/ConsumidorSaldos/Procesador.cs"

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
kcc() { "${CLI}/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
sin_cr() { tr -d '\r'; }

comprobar_entorno() {
  for f in "$LEGADO" "$NET"; do
    [ -f "$f" ] || fallar "Falta el archivo $(basename "$f") en datos/. Actualice el repositorio."
  done
  for f in "${PLANTILLAS}/productor.json" "${PLANTILLAS}/consumidor.json" "${ACT_DIR}/legado.sh"; do
    [ -f "$f" ] || fallar "Falta ${f#"$RAIZ"/}. Actualice el repositorio."
  done
  command -v dotnet >/dev/null 2>&1 || fallar "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
  command -v curl >/dev/null 2>&1 || fallar "No se encontró curl."
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}
bridge_responde() { [ "$(curl -s -o /dev/null --max-time 15 -w '%{http_code}' "${BRIDGE}/" 2>/dev/null)" = "200" ]; }

# Verdadero si el bloque del punto $1 de Procesador.cs ya no tiene la marca.
punto_resuelto() {
  [ -f "$PROCESADOR" ] && awk -v n="$1" '
    index($0, "// Punto " n ", inicio") { dentro = 1; hay = 1 }
    index($0, "// Punto " n ", fin") { dentro = 0 }
    dentro && index($0, "COMPLETAR ACT-05") { marca = 1 }
    END { exit (marca || !hay) }' "$PROCESADOR"
}
comprobar_puntos() {
  faltan=""
  for p in 1 2; do punto_resuelto "$p" || faltan="${faltan}${faltan:+ y }el punto ${p}"; done
  [ -z "$faltan" ] || fallar "Al consumidor de ACT-05 le falta completar ${faltan} de Procesador.cs. Ejecute bash ${ACT05_REL}/restaurar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$1"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }
particiones_de() { kt --describe --topic "$1" 2>/dev/null | sin_cr | grep -c "Partition: "; }

# El broker puede tardar un momento en soltar un nombre recién borrado.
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

# Los eventos del topic, "partición|clave|valor". Sin grupo, no deja offsets.
leer_topic() {
  fin_por_particion "$1" | while read -r p n; do
    [ "$n" -gt 0 ] || continue
    kcc --topic "$1" --partition "$p" --offset earliest --max-messages "$n" --timeout-ms 20000 \
      --formatter-property print.key=true --formatter-property "key.separator=|" 2>/dev/null | sin_cr | sed "s/^/${p}|/"
  done
}

# Publica un pago de prueba por el Bridge en el formato $1. Deja la respuesta en la salida.
publicar_prueba() {
  curl -s -S --max-time 15 -X POST "${BRIDGE}/topics/${TOPIC_PRUEBA}" -H "Content-Type: $1" \
    -d "{\"records\":[{\"key\":\"${CUENTA_PRUEBA}\",\"value\":\"{\\\"id\\\":\\\"a0600000-0000-4000-8000-000000000099\\\",\\\"cuenta\\\":\\\"${CUENTA_PRUEBA}\\\",\\\"monto\\\":1000.00,\\\"moneda\\\":\\\"COP\\\",\\\"fecha\\\":\\\"2026-11-27T13:00:00-05:00\\\"}\"}]}"
}
# Particiones donde está una clave en el topic de prueba leído en el archivo $1.
particiones_de_clave() { awk -F'|' -v c="$2" '$2==c {print $1}' "$1" | sort -nu | tr '\n' ' ' | sed 's/ $//'; }

# Imprime "confirmados lag" del grupo sobre pagos-act06. Una partición sin offset cuenta como 0.
leidos_y_lag() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}

# Cantidad de consumidores conectados al grupo.
miembros_activos() {
  g="${1:-$GRUPO}"
  kcg --describe --group "$g" --members 2>/dev/null | sin_cr | awk -v g="$g" '$1==g {n++} END {print n+0}'
}

# Espera hasta que la función dé el valor pedido, como máximo $3 segundos.
esperar_valor() {
  funcion="$1"; valor="$2"; max="$3"; limite=$(( $(date +%s) + max ))
  until [ "$($funcion)" = "$valor" ]; do
    [ "$(date +%s)" -gt "$limite" ] && return 1
    sleep 1
  done
}

# --- Los pagos de cada camino. $1 es el archivo que dejó leer_topic ---

# Pagos válidos, "id cuenta monto", de líneas clave|valor cuya clave es la cuenta.
pagos_validos() {
  sin_cr | sed -n 's/^\(CTA-[0-9]*\)|{"id":"\([0-9a-f-]*\)","cuenta":"\1","monto":\([0-9.]*\),"moneda":"[A-Z]*","fecha":"[^"]*"}$/\2 \1 \3/p'
}
esperados_legado() { pagos_validos < "$LEGADO"; }
# Líneas de act06-legado.txt que están tal cual en el topic, contando repeticiones.
legado_en_topic() { cut -d'|' -f2- "$1" | grep -Fx -f "$TMP/legado.txt"; }
# Pagos válidos del topic que no son del legado, es decir, los del productor .NET.
net_en_topic() {
  cut -d'|' -f2- "$1" | pagos_validos > "$TMP/validos.txt"
  { esperados_legado | sed 's/^/l /'; sed 's/^/t /' "$TMP/validos.txt"; } | awk '$1=="l" {l[$2]=1; next} !($2 in l) {print $2, $3, $4}'
}
# Particiones por cuenta y camino, "cuenta net=P legado=P". La clave se compara sin comillas,
# para ver también lo que llegó en otro formato.
particiones_por_camino() {
  { esperados_legado | awk '{print "l", $1}'; awk -F'|' '{k=$2; gsub(/"/, "", k); v=$0; gsub(/\\/, "", v)
      id=""; if (match(v, /"id":"[0-9a-f-]*"/)) id=substr(v, RSTART+6, RLENGTH-7); print "t", $1, k, id}' "$1"; } | awk '
    $1=="l" {l[$2]=1; next}
    { c[$3]=1; d=($4 in l ? "legado" : "net"); if (!(($3,d,$2) in v)) { v[$3,d,$2]=1; p[$3,d]=p[$3,d] (p[$3,d]=="" ? "" : ",") $2 } }
    END { for (k in c) printf "%s net=%s legado=%s\n", k, p[k,"net"], p[k,"legado"] }' | sort
}
sumar() { awk '{s[$1]+=$2} END {for (c in s) printf "%s %.2f\n", c, s[c]}' | sort; }
esperados_net() { sin_cr < "$NET" | grep .; }
# Lo que debe quedar en el libro. Todo sale de los archivos de datos y nada del topic.
esperados() { esperados_legado; esperados_net; }
una_linea() { tr '\n' ';' | sed 's/;$//'; }

# --- Lo que hay en mi-saldos.json, sin depender de jq ---

saldos_reales() { [ -f "$MI_SALDOS" ] && sin_cr < "$MI_SALDOS" | sed -n 's/^ *"\(CTA-[0-9]*\)": *\([0-9.-]*\),\{0,1\}$/\1 \2/p' | sumar; }
ids_aplicados() { [ -f "$MI_SALDOS" ] && sin_cr < "$MI_SALDOS" | sed -n 's/^ *"\([0-9a-f]\{8\}-[0-9a-f-]*\)",\{0,1\}$/\1/p'; }
cuantos_aplicados() { ids_aplicados | grep -c .; }
# "cuenta esperado real diferencia" por cuenta. $1 archivo con "id cuenta monto".
comparar_saldos() {
  { awk '{print $2, $3}' "$1" | sumar | sed 's/^/e /'; saldos_reales | sed 's/^/r /'; } | awk '
    { c[$2]=1; v[$1, $2]=$3 }
    END { for (k in c) printf "%s %.2f %.2f %.2f\n", k, v["e", k], v["r", k], v["r", k]-v["e", k] }' | sort
}

# Compila las aplicaciones de la práctica en apps/. Se muestra la salida de dotnet solo si falla.
compilar() { bash "${RAIZ}/bin/compilar.sh" productor consumidor-saldos || exit 1; }

# El productor publica sus 9 pagos y termina. Deja su código de salida en CODIGO.
publicar_net() {
  ( cd "$RAIZ" && dotnet apps/productor/Pagos.Productor.dll --configuracion "${ACT_REL}/mi-productor.json" \
      "--Kafka:bootstrap.servers=${BOOTSTRAP}" ) > "$1" 2>&1
  CODIGO=$?
}

# Arranca el consumidor en segundo plano y deja su PID en PID_APP. $1 archivo de salida, el resto opciones.
arrancar() {
  archivo="$1"; shift
  en_fondo dotnet apps/consumidor-saldos/ConsumidorSaldos.dll \
    --configuracion "${ACT_REL}/mi-consumidor.json" "--Kafka:bootstrap.servers=${BOOTSTRAP}" "$@" > "$archivo" 2>&1
  imprime_en "$archivo"
}
