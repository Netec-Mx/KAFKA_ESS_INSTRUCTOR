#!/usr/bin/env bash
# Comprueba el estado final de ACT-01 sin modificar nada.
set -u
. "$(dirname "$0")/comun.sh"

ESPERADOS=9
fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno

if topic_existe; then
  n="$(eventos_en_topic)"
  if [ "$n" = "$ESPERADOS" ]; then
    ok "El topic ${TOPIC} existe con ${n} eventos"
  elif [ "$n" -lt 6 ]; then
    pendiente "El topic ${TOPIC} tiene ${n} eventos y se esperaban ${ESPERADOS}" \
      "Publique datos/act01-pagos.txt con el productor de consola, desde el archivo (R2)."
  elif [ "$n" -lt "$ESPERADOS" ]; then
    pendiente "El topic ${TOPIC} tiene ${n} eventos y se esperaban ${ESPERADOS}" \
      "Falta publicar datos/act01-pagos-tarde.txt (R4)."
  else
    pendiente "El topic ${TOPIC} tiene ${n} eventos y se esperaban ${ESPERADOS}" \
      "Se publicó algún archivo más de una vez. Ejecute preparar.sh y empiece de nuevo."
  fi
else
  pendiente "No existe el topic ${TOPIC}" \
    "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (R1)."
fi

for g in $GRUPOS; do
  case "$g" in
    contabilidad) pista="Consuma con --group contabilidad --from-beginning (R3) y déjelo activo mientras publica act01-pagos-tarde.txt (R4)." ;;
    antifraude)   pista="Vuelva a levantar el consumidor con --group antifraude y sin --from-beginning (R5)." ;;
    auditoria)    pista="Consuma con --group auditoria --from-beginning (R7)." ;;
  esac
  if grupo_existe "$g"; then
    set -- $(leidos_y_lag "$g")
    leidos="$1"; lag="$2"
    if [ "$leidos" = "$ESPERADOS" ] && [ "$lag" = "0" ]; then
      ok "El grupo ${g} leyó los ${ESPERADOS} eventos (lag 0)"
    else
      pendiente "El grupo ${g} leyó ${leidos} de ${ESPERADOS} eventos (lag ${lag})" "$pista"
    fi
  else
    pendiente "No existe el grupo ${g}" "$pista"
  fi
done

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-01 completa"
  exit 0
fi
error "ACT-01 tiene ${fallos} punto(s) pendiente(s)"
exit 1
