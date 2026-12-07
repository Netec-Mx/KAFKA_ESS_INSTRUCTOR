#!/usr/bin/env bash
# Deja ACT-03 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, así que se puede repetir. Los archivos completos
# están en la carpeta restaurar de esta práctica.
set -u
. "$(dirname "$0")/comun.sh"

COMPLETOS="${ACT_DIR}/restaurar"
for f in productor consumidor; do
  [ -f "${COMPLETOS}/${f}.json" ] || fallar "No existe ${ACT_REL}/restaurar/${f}.json. Actualice el repositorio."
done

TMP="$(mktemp -d)"
trap 'detener_todo; rm -rf "$TMP"' EXIT

bash "${ACT_DIR}/preparar.sh" || exit 1

info "Copiando los archivos completos a mi-productor.json y mi-consumidor.json"
cp "${COMPLETOS}/productor.json" "$MI_PRODUCTOR" && cp "${COMPLETOS}/consumidor.json" "$MI_CONSUMIDOR" || fallar "No se pudieron copiar los archivos completos."

info "Creando el topic ${TOPIC} con ${PARTICIONES} particiones"
crear_topic "$TOPIC" || fallar "No se pudo crear el topic ${TOPIC}."

info "Publicando ${ESPERADOS} pagos con el productor .NET"
productor "--Kafka:bootstrap.servers=${BOOTSTRAP}" > "$TMP/productor.txt" 2>&1 || { cat "$TMP/productor.txt"; fallar "El productor .NET falló."; }

info "El consumidor .NET procesa los ${ESPERADOS} pagos"
consumir_y_detener "$ESPERADOS" "$TMP/consumidor.txt"
set -- $(leidos_y_lag)
[ "$1" = "$ESPERADOS" ] && [ "$2" = "0" ] || { cat "$TMP/consumidor.txt"; fallar "El grupo ${GRUPO} quedó con ${1} leídos y lag ${2}."; }

ok "ACT-03 restaurada en su estado final"
