#!/usr/bin/env bash
# Deja ACT-06 en su punto de partida y compila las aplicaciones. Borra solo los topics
# pagos-act06, pagos-act06-errores y pagos-act06-prueba, los grupos saldos-act06 y
# lectura-act06 y los archivos mi-*.json de esta carpeta, si existen.
# Exige que el consumidor de ACT-05 tenga sus dos puntos completos. Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

comprobar_entorno
ok "Kafka responde en ${BOOTSTRAP}"
bridge_responde || fallar "El Bridge no responde en ${BRIDGE}. Ejecute bash bin/levantar.sh desde la raíz del repo y repita."
ok "El Bridge responde en ${BRIDGE}"
comprobar_puntos
ok "El consumidor de ACT-05 tiene sus dos puntos completos"

# Primero se revisa que no haya consumidores conectados, para no borrar a medias.
borrar=""
for g in $GRUPOS; do
  if grupo_existe "$g"; then
    n="$(miembros_activos "$g")"
    [ "$n" = "0" ] || fallar "El grupo ${g} tiene ${n} consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita. Uno que se cerró de golpe tarda unos 10 s en salir."
    borrar="${borrar} ${g}"
  fi
done

info "Compilando las aplicaciones"
compilar

for g in $borrar; do
  info "Se borra el grupo ${g} y sus offsets"
  kcg --delete --group "$g" >/dev/null 2>&1 || fallar "No se pudo borrar el grupo ${g}."
done

for t in $TOPICS; do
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

ok "ACT-06 en su punto de partida. No existen los topics y grupos de la práctica ni los archivos mi-*.json"
