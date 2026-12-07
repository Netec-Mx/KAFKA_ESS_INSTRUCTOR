#!/usr/bin/env bash
# Deja ACT-02 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, así que se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

bash "${ACT_DIR}/preparar.sh" || exit 1

for t in "$TOPIC" "$TOPIC_SC"; do
  info "Creando el topic ${t} con ${PARTICIONES} particiones"
  kt --create --topic "$t" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null || fallar "No se pudo crear el topic ${t}."
done

info "Publicando act02-con-clave.txt con clave"
publicar_con_clave "$CON_CLAVE" || fallar "No se pudo publicar act02-con-clave.txt."
info "Publicando act02-sin-clave.txt sin clave"
kcp --topic "$TOPIC_SC" < "$SIN_CLAVE" || fallar "No se pudo publicar act02-sin-clave.txt."
[ "$(particiones_con_eventos "$TOPIC_SC")" -gt 1 ] || fallar "Los pagos sin clave cayeron en una sola partición. Ejecute restaurar.sh de nuevo."

n_clave=$(sin_cr < "$CON_CLAVE" | grep -c .)
info "Publicando act02-durante-r5.txt con clave"
publicar_con_clave "$CON_CLAVE_DURANTE" || fallar "No se pudo publicar act02-durante-r5.txt."
n_clave=$((n_clave + $(sin_cr < "$CON_CLAVE_DURANTE" | grep -c .)))
info "El grupo ${GRUPO} lee los ${n_clave} pagos"
kcc --topic "$TOPIC" --group "$GRUPO" --from-beginning --max-messages "$n_clave" --timeout-ms 30000 >/dev/null 2>&1

info "Publicando act02-con-clave-tarde.txt con clave"
publicar_con_clave "$CON_CLAVE_TARDE" || fallar "No se pudo publicar act02-con-clave-tarde.txt."

info "Reposicionando ${GRUPO} al principio y reprocesando todo"
kcg --reset-offsets --group "$GRUPO" --topic "$TOPIC" --to-earliest --execute >/dev/null 2>&1 || fallar "No se pudo reposicionar el grupo ${GRUPO}."
n=$((n_clave + $(sin_cr < "$CON_CLAVE_TARDE" | grep -c .)))
kcc --topic "$TOPIC" --group "$GRUPO" --max-messages "$n" --timeout-ms 30000 >/dev/null 2>&1
set -- $(leidos_y_lag)
[ "$1" = "$n" ] && [ "$2" = "0" ] || fallar "El grupo ${GRUPO} quedó con ${1} leídos y lag ${2}."

ok "ACT-02 restaurada en su estado final"
