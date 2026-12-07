#!/usr/bin/env bash
# Deja ACT-01 en su punto de partida. Borra solo el topic pagos-act01 y los grupos
# contabilidad, antifraude y auditoria, si existen. Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

comprobar_entorno
ok "Kafka responde en ${BOOTSTRAP}"

# Primero se revisa que ningún grupo tenga consumidores conectados, para no borrar a medias.
borrar=""
for g in $GRUPOS; do
  if grupo_existe "$g"; then
    n="$(miembros_activos "$g")"
    [ "$n" = "0" ] || fallar "El grupo ${g} tiene ${n} consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita."
    borrar="${borrar} ${g}"
  fi
done

for g in $borrar; do
  info "Se borra el grupo ${g} y sus offsets"
  kcg --delete --group "$g" >/dev/null 2>&1 || fallar "No se pudo borrar el grupo ${g}."
done

if topic_existe; then
  info "Se borra el topic ${TOPIC} y sus eventos"
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || fallar "No se pudo borrar el topic ${TOPIC}."
  n=0
  while topic_existe; do
    n=$((n + 1))
    [ "$n" -gt 30 ] && fallar "El topic ${TOPIC} sigue existiendo después de 30 s. Repita en un momento."
    sleep 1
  done
fi

ok "ACT-01 en su punto de partida. No existen el topic ${TOPIC} ni los grupos${borrar:- de la práctica}"
