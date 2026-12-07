#!/usr/bin/env bash
# Deja ACT-04 en su punto de partida y compila las aplicaciones. Borra solo el topic pagos-act04,
# los grupos liquidacion-act04, liquidacion-act04-earliest y liquidacion-act04-latest,
# y los archivos mi-*.json, mi-earliest.txt y mi-latest.txt de esta carpeta, si existen.
# Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

comprobar_entorno
ok "Kafka responde en ${BOOTSTRAP}"

# Primero se revisa que no haya nada corriendo, para no borrar a medias.
borrar=""
for g in $GRUPOS; do
  if grupo_existe "$g"; then
    n="$(miembros_activos "$g")"
    [ "$n" = "0" ] || fallar "El grupo ${g} tiene ${n} consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita. Uno que se cerró de golpe tarda unos 10 s en salir."
    borrar="${borrar} ${g}"
  fi
done
hay_topic=no
if topic_existe "$TOPIC"; then
  hay_topic=si
  topic_crece && fallar "El topic ${TOPIC} sigue recibiendo pagos. Detenga el productor con Ctrl+C y repita."
fi

info "Compilando las aplicaciones"
compilar

for g in $borrar; do
  info "Se borra el grupo ${g} y sus offsets"
  kcg --delete --group "$g" >/dev/null 2>&1 || fallar "No se pudo borrar el grupo ${g}."
done

if [ "$hay_topic" = "si" ]; then
  info "Se borra el topic ${TOPIC} y sus eventos"
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || fallar "No se pudo borrar el topic ${TOPIC}."
  n=0
  while topic_existe "$TOPIC"; do
    n=$((n + 1))
    [ "$n" -gt 30 ] && fallar "El topic ${TOPIC} sigue existiendo después de 30 s. Repita en un momento."
    sleep 1
  done
fi

for f in "$ACT_DIR"/mi-*.json "$MI_EARLIEST" "$MI_LATEST"; do
  [ -f "$f" ] || continue
  info "Se borra ${ACT_REL}/$(basename "$f")"
  rm -f "$f" || fallar "No se pudo borrar $(basename "$f")."
done

ok "ACT-04 en su punto de partida. No existen el topic ${TOPIC}, los grupos de la práctica ni los archivos mi-*"
