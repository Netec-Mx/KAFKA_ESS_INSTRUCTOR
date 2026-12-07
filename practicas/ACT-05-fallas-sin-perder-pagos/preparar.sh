#!/usr/bin/env bash
# Deja ACT-05 en su punto de partida. Borra solo los topics pagos-act05 y
# pagos-act05-errores, el grupo saldos-act05 y los archivos mi-*.json de esta carpeta.
# Deja ConsumidorSaldos/Procesador.cs en su versión inicial, después de guardar la que
# hubiera en mi-procesador-anterior.txt, y compila la aplicación. Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

comprobar_entorno
ok "Kafka responde en ${BOOTSTRAP}"

# Primero se revisa que no haya consumidores conectados, para no borrar a medias.
hay_grupo=no
if grupo_existe "$GRUPO"; then
  hay_grupo=si
  n="$(miembros_activos)"
  [ "$n" = "0" ] || fallar "El grupo ${GRUPO} tiene ${n} consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita. Uno que se cerró de golpe tarda unos 10 s en salir."
fi

if [ ! -f "$PROCESADOR" ]; then
  info "Se copia plantillas/Procesador.cs a ${PROCESADOR#"$RAIZ"/}"
  cp "$INICIAL" "$PROCESADOR" || fallar "No se pudo escribir Procesador.cs."
elif ! cmp -s "$INICIAL" "$PROCESADOR"; then
  info "Se guarda Procesador.cs en ${ACT_REL}/$(basename "$MI_ANTERIOR")"
  cp "$PROCESADOR" "$MI_ANTERIOR" || fallar "No se pudo guardar Procesador.cs."
  info "Se vuelve Procesador.cs a su versión inicial, con los dos puntos por completar"
  cat "$INICIAL" > "$PROCESADOR" || fallar "No se pudo escribir Procesador.cs."
fi

info "Compilando la aplicación"
compilar || exit 1

if [ "$hay_grupo" = "si" ]; then
  info "Se borra el grupo ${GRUPO} y sus offsets"
  kcg --delete --group "$GRUPO" >/dev/null 2>&1 || fallar "No se pudo borrar el grupo ${GRUPO}."
fi

for t in "$TOPIC" "$TOPIC_ERRORES"; do
  if topic_existe "$t"; then
    info "Se borra el topic ${t} y sus eventos"
    kt --delete --topic "$t" >/dev/null 2>&1 || fallar "No se pudo borrar el topic ${t}."
    n=0
    while topic_existe "$t"; do
      n=$((n + 1))
      [ "$n" -gt 30 ] && fallar "El topic ${t} sigue existiendo después de 30 s. Repita en un momento."
      sleep 1
    done
  fi
done

for f in "$ACT_DIR"/mi-*.json "${MI_SALDOS}.tmp"; do
  [ -f "$f" ] || continue
  info "Se borra ${ACT_REL}/$(basename "$f")"
  rm -f "$f" || fallar "No se pudo borrar $(basename "$f")."
done

ok "ACT-05 en su punto de partida. No existen los topics ${TOPIC} y ${TOPIC_ERRORES}, el grupo ${GRUPO} ni los archivos mi-*.json"
