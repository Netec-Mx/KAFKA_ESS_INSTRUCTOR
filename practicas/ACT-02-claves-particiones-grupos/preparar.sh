#!/usr/bin/env bash
# Deja ACT-02 en su punto de partida. Borra solo los topics pagos-act02 y
# pagos-act02-sin-clave y los grupos liquidacion y lectura-act02, si existen.
# Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

comprobar_entorno
ok "Kafka responde en ${BOOTSTRAP}"

# Primero se revisa que ningún grupo tenga consumidores conectados, para no borrar a medias.
borrar=""
for g in "$GRUPO" "$GRUPO_LECTURA"; do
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

for t in "$TOPIC" "$TOPIC_SC"; do
  if topic_existe "$t"; then
    info "Se borra el topic ${t} y sus eventos"
    borrar_topic "$t"
  fi
done

ok "ACT-02 en su punto de partida. No existen los topics ${TOPIC} y ${TOPIC_SC} ni los grupos ${GRUPO} y ${GRUPO_LECTURA}"
