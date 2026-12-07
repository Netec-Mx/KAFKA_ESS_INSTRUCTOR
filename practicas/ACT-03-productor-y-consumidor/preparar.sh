#!/usr/bin/env bash
# Deja ACT-03 en su punto de partida y compila las aplicaciones. Borra solo los topics pagos-act03
# y pagos-act03-acks, los grupos procesador-pagos y lectura-act03 y los archivos
# mi-*.json de esta carpeta, si existen. Se puede repetir.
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

info "Compilando las aplicaciones"
compilar

for g in $borrar; do
  info "Se borra el grupo ${g} y sus offsets"
  kcg --delete --group "$g" >/dev/null 2>&1 || fallar "No se pudo borrar el grupo ${g}."
done

for t in "$TOPIC" "$TOPIC_ACKS"; do
  if topic_existe "$t"; then
    info "Se borra el topic ${t} y sus eventos"
    borrar_topic "$t"
  fi
done

for f in "$ACT_DIR"/mi-*.json; do
  [ -f "$f" ] || continue
  info "Se borra ${ACT_REL}/$(basename "$f")"
  rm -f "$f" || fallar "No se pudo borrar $(basename "$f")."
done

ok "ACT-03 en su punto de partida. No existen los topics ${TOPIC} y ${TOPIC_ACKS}, los grupos ${GRUPO} y ${GRUPO_LECTURA} ni los archivos mi-*.json"
