#!/usr/bin/env bash
# Deja ACT-01 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, así que se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

bash "${ACT_DIR}/preparar.sh" || exit 1

info "Creando el topic ${TOPIC} con ${PARTICIONES} particiones"
kt --create --topic "$TOPIC" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null || fallar "No se pudo crear el topic ${TOPIC}."

info "Publicando act01-pagos.txt y act01-pagos-tarde.txt"
kcp --topic "$TOPIC" < "$PAGOS" || fallar "No se pudo publicar act01-pagos.txt."
kcp --topic "$TOPIC" < "$PAGOS_TARDE" || fallar "No se pudo publicar act01-pagos-tarde.txt."

for g in $GRUPOS; do
  info "El grupo ${g} lee los 9 eventos"
  kcc --topic "$TOPIC" --group "$g" --from-beginning --max-messages 9 --timeout-ms 30000 >/dev/null 2>&1
  set -- $(leidos_y_lag "$g")
  [ "$1" = "9" ] && [ "$2" = "0" ] || fallar "El grupo ${g} quedó con ${1} leídos y lag ${2}."
done

ok "ACT-01 restaurada en su estado final"
