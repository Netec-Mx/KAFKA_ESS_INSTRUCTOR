#!/usr/bin/env bash
# Código común de los scripts de ACT-05. Se carga con
#   . "$(dirname "$0")/comun.sh"
# El bootstrap sale de KAFKA_BOOTSTRAP y, si no está definida, usa el del laboratorio.

ACT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${ACT_DIR}/../.." && pwd)"
CLI="${RAIZ}/cli"
DATOS="${RAIZ}/datos"
# Rutas relativas a la raíz, porque .NET en Windows no entiende las rutas /c/... de Git Bash.
ACT_REL="practicas/$(basename "$ACT_DIR")"

BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:32100}"
TOPIC="pagos-act05"
TOPIC_ERRORES="pagos-act05-errores"
PARTICIONES=3
GRUPO="saldos-act05"
SEPARADOR="|"
PAGOS="${DATOS}/act05-pagos.txt"
MEZCLA="${DATOS}/act05-mezcla.txt"
MI_CONSUMIDOR="${ACT_DIR}/mi-consumidor.json"
MI_SALDOS="${ACT_DIR}/mi-saldos.json"
# Copia del código del alumno que guarda preparar.sh antes de volver al inicial.
MI_ANTERIOR="${ACT_DIR}/mi-procesador-anterior.txt"
# Código de trabajo del alumno. Git lo ignora y preparar.sh lo crea desde plantillas/.
PROCESADOR="${ACT_DIR}/ConsumidorSaldos/Procesador.cs"
INICIAL="${ACT_DIR}/plantillas/Procesador.cs"
COMPLETO="${ACT_DIR}/restaurar/Procesador.cs"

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
  for f in "$PAGOS" "$MEZCLA"; do
    [ -f "$f" ] || fallar "Falta el archivo $(basename "$f") en datos/. Actualice el repositorio."
  done
  for f in "${ACT_DIR}/plantillas/consumidor.json" "$INICIAL" "$COMPLETO"; do
    [ -f "$f" ] || fallar "Falta ${f#"$RAIZ"/}. Actualice el repositorio."
  done
  command -v dotnet >/dev/null 2>&1 || fallar "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
  kt --list >/dev/null 2>&1 || fallar "Kafka no responde en ${BOOTSTRAP}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
}

topic_existe() { kt --list 2>/dev/null | sin_cr | grep -qx "$1"; }
grupo_existe() { kcg --list 2>/dev/null | sin_cr | grep -qx "$1"; }

# $1 topic, $2 particiones. El broker puede tardar un momento en soltar un nombre recién borrado.
crear_topic() {
  n=0
  until kt --create --topic "$1" --partitions "$2" --replication-factor 1 >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -gt 5 ] && return 1
    sleep 1
  done
}

# Publica en pagos-act05 un archivo con líneas clave|valor.
publicar() {
  kcp --topic "$TOPIC" --reader-property parse.key=true --reader-property "key.separator=${SEPARADOR}" < "$1" 2>/dev/null
}

# Una línea "partición eventos" por partición, ordenada por partición.
fin_por_particion() {
  kgo --topic "$1" 2>/dev/null | sin_cr | awk -F: -v t="$1" '$1==t {print $2, $3}' | sort -n
}
eventos_en_topic() { fin_por_particion "$1" | awk '{s+=$2} END {print s+0}'; }

# Eventos del topic de errores, "encabezados<TAB>clave<TAB>valor". Sin grupo, no deja offsets.
leer_errores() {
  fin_por_particion "$TOPIC_ERRORES" | while read -r p n; do
    [ "$n" -gt 0 ] || continue
    kcc --topic "$TOPIC_ERRORES" --partition "$p" --offset earliest --max-messages "$n" --timeout-ms 20000 \
      --formatter-property print.headers=true --formatter-property print.key=true 2>/dev/null | sin_cr
  done
}

# Imprime "confirmados lag" del grupo sobre pagos-act05. Una partición sin offset cuenta como 0.
leidos_y_lag() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '
    $2==t { c += ($4=="-" ? 0 : $4); l += ($6=="-" ? $5 : $6) }
    END { print c+0, l+0 }'
}
confirmados() { set -- $(leidos_y_lag); echo "$1"; }

# Cantidad de consumidores conectados al grupo.
miembros_activos() {
  kcg --describe --group "$GRUPO" --members 2>/dev/null | sin_cr | awk -v g="$GRUPO" '$1==g {n++} END {print n+0}'
}

# Espera hasta que la función dé el valor pedido, como máximo $3 segundos.
esperar_valor() {
  funcion="$1"; valor="$2"; max="$3"; limite=$(( $(date +%s) + max ))
  until [ "$($funcion)" = "$valor" ]; do
    [ "$(date +%s)" -gt "$limite" ] && return 1
    sleep 1
  done
}

# --- Lo esperado, calculado siempre desde los archivos de datos ---

# Pagos válidos, "id cuenta monto". Una línea sin alguno de los cinco campos no es un pago.
PATRON='^[^|]*|{"id":"\([0-9a-f-]*\)","cuenta":"\(CTA-[0-9]*\)","monto":\([0-9.]*\),"moneda":"[A-Z]*","fecha":"[^"]*"}$'
pagos_validos() { cat "$@" | sin_cr | sed -n "s/${PATRON}/\1 \2 \3/p"; }
# Valores inválidos, sin la clave.
valores_invalidos() { cat "$@" | sin_cr | sed "/${PATRON}/d" | cut -d"$SEPARADOR" -f2-; }
sumar() { awk '{s[$1]+=$2} END {for (c in s) printf "%s %.2f\n", c, s[c]}' | sort; }
saldos_esperados() { pagos_validos "$@" | awk '{print $2, $3}' | sumar; }

# --- Lo que hay en mi-saldos.json, sin depender de jq ---

saldos_reales() { [ -f "$MI_SALDOS" ] && sin_cr < "$MI_SALDOS" | sed -n 's/^ *"\(CTA-[0-9]*\)": *\([0-9.-]*\),\{0,1\}$/\1 \2/p' | sumar; }
ids_aplicados() { [ -f "$MI_SALDOS" ] && sin_cr < "$MI_SALDOS" | sed -n 's/^ *"\([0-9a-f]\{8\}-[0-9a-f-]*\)",\{0,1\}$/\1/p'; }
cuantos_aplicados() { ids_aplicados | grep -c .; }
ids_repetidos() { ids_aplicados | sort | uniq -d; }
# Ids de los archivos indicados que no están en el libro.
ids_faltantes() {
  { ids_aplicados | sed 's/^/a /'; pagos_validos "$@" | sed 's/^/p /'; } | awk '
    $1=="a" {vistos[$2]=1; next} !($2 in vistos) {print $2}' | sort
}
# "cuenta esperado real diferencia" por cuenta.
comparar_saldos() {
  { saldos_esperados "$@" | sed 's/^/e /'; saldos_reales | sed 's/^/r /'; } | awk '
    { c[$2]=1; v[$1, $2]=$3 }
    END { for (k in c) printf "%s %.2f %.2f %.2f\n", k, v["e", k], v["r", k], v["r", k]-v["e", k] }' | sort
}
una_linea() { tr '\n' ';' | sed 's/;$//'; }

# --- Código del alumno ---

# Pasa el punto $1 de la versión completa al Procesador.cs de trabajo.
completar_punto() {
  awk -v n="$1" '
    index($0, "// Punto " n ", inicio") { dentro = 1; if (FNR!=NR) { print; printf "%s", bloque }; next }
    index($0, "// Punto " n ", fin") { dentro = 0 }
    FNR==NR { if (dentro) bloque = bloque $0 "\n"; next }
    !dentro { print }' "$COMPLETO" "$PROCESADOR" > "${PROCESADOR}.nuevo" && cat "${PROCESADOR}.nuevo" > "$PROCESADOR" && rm -f "${PROCESADOR}.nuevo"
}
# Verdadero si el bloque del punto $1 ya no tiene la marca.
punto_resuelto() {
  awk -v n="$1" '
    index($0, "// Punto " n ", inicio") { dentro = 1 }
    index($0, "// Punto " n ", fin") { dentro = 0 }
    dentro && index($0, "COMPLETAR ACT-05") { marca = 1 }
    END { exit marca }' "$PROCESADOR"
}

compilar() { bash "${RAIZ}/bin/compilar.sh" consumidor-saldos; }

# Arranca el consumidor en segundo plano y deja su PID en PID_APP. $1 archivo de salida, el resto opciones.
arrancar() {
  archivo="$1"; shift
  en_fondo dotnet apps/consumidor-saldos/ConsumidorSaldos.dll \
    --configuracion "${ACT_REL}/mi-consumidor.json" "--Kafka:bootstrap.servers=${BOOTSTRAP}" "$@" > "$archivo" 2>&1
  imprime_en "$archivo"
}
