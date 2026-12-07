#!/usr/bin/env bash
# Código común de los envoltorios de la CLI de Kafka 4.2.1.
# Los scripts de Apache fallan si la ruta tiene espacios. Estos envoltorios llaman
# a java directamente, con todas las rutas entre comillas.
# Uso desde un envoltorio
#   . "$(dirname "$0")/lib-cli.sh"
#   cli_ejecutar <clase de Kafka> <heap por defecto> "$@"

KAFKA_DIST="kafka_2.13-4.2.1"
JAVA_MINIMA=17

cli_error() {
  echo "[ERROR] $*" >&2
  exit 1
}

# Ruta absoluta de la raíz del repo, calculada desde la ubicación de este archivo.
cli_raiz() {
  ( cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd )
}

# En Git Bash, java es un programa de Windows y necesita rutas C:/...
cli_ruta_java() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -m "$1"
  else
    printf '%s\n' "$1"
  fi
}

cli_buscar_java() {
  if [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
    printf '%s\n' "${JAVA_HOME}/bin/java"
  elif command -v java >/dev/null 2>&1; then
    command -v java
  else
    return 1
  fi
}

# Devuelve la versión mayor de java. "1.8.0_x" da 8, "21.0.1" da 21.
cli_version_java() {
  v=$("$1" -version 2>&1 | sed -n 's/.*version "\([^"]*\)".*/\1/p' | head -1)
  mayor=$(printf '%s' "$v" | cut -d. -f1)
  if [ "$mayor" = "1" ]; then
    mayor=$(printf '%s' "$v" | cut -d. -f2)
  fi
  printf '%s\n' "$mayor"
}

cli_ejecutar() {
  clase="$1"
  heap_defecto="$2"
  shift 2

  raiz="$(cli_raiz)"
  dist="${raiz}/tools/${KAFKA_DIST}"

  if [ ! -d "${dist}/libs" ] || ! ls "${dist}/libs/" 2>/dev/null | grep -q '^kafka-clients-.*\.jar$'; then
    cli_error "No se encontró la CLI de Kafka en tools/${KAFKA_DIST}. Ejecute desde la raíz del repo el comando bash bin/herramientas.sh"
  fi

  java_bin="$(cli_buscar_java)" || cli_error "No se encontró java. Instale Java ${JAVA_MINIMA} o superior (se recomienda 21), abra una terminal nueva y repita el comando."
  java_mayor="$(cli_version_java "$java_bin")"
  case "$java_mayor" in
    ''|*[!0-9]*) cli_error "No se pudo leer la versión de ${java_bin}. Ejecute java -version y confirme que es ${JAVA_MINIMA} o superior." ;;
  esac
  if [ "$java_mayor" -lt "$JAVA_MINIMA" ]; then
    cli_error "Se encontró Java ${java_mayor} en ${java_bin} y Kafka 4.2.1 exige ${JAVA_MINIMA} o superior. Instale Java 21, o defina JAVA_HOME con la carpeta de un Java ${JAVA_MINIMA} o superior, y repita el comando."
  fi

  # El asterisco va dentro de las comillas. Lo expande java, no bash.
  cp_libs="$(cli_ruta_java "${dist}/libs")/*"
  log_conf="$(cli_ruta_java "${dist}/config/tools-log4j2.yaml")"
  log_dir="$(cli_ruta_java "${dist}/logs")"

  # Mismos valores por defecto que bin/kafka-run-class.sh de Apache.
  heap="${KAFKA_HEAP_OPTS:-$heap_defecto}"
  jvm="${KAFKA_JVM_PERFORMANCE_OPTS:--server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15}"

  # heap, jvm y KAFKA_OPTS se separan en palabras a propósito, como en Apache.
  exec "$java_bin" $heap $jvm \
    "-Dkafka.logs.dir=${log_dir}" \
    "-Dlog4j2.configurationFile=${log_conf}" \
    -cp "$cp_libs" ${KAFKA_OPTS:-} \
    "$clase" "$@"
}
