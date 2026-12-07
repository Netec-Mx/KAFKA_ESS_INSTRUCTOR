#!/usr/bin/env bash
# Deja ACT-05 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, que guarda el código del alumno, y copia encima la
# versión completa de restaurar/. Se puede repetir.
set -u
. "$(dirname "$0")/comun.sh"

TMP="$(mktemp -d)"
trap 'detener_todo; rm -rf "$TMP"' EXIT

bash "${ACT_DIR}/preparar.sh" || exit 1

info "Copiando la plantilla a mi-consumidor.json y la versión completa de Procesador.cs"
cp "${ACT_DIR}/plantillas/consumidor.json" "$MI_CONSUMIDOR" && cat "$COMPLETO" > "$PROCESADOR" || fallar "No se pudieron copiar los archivos."
compilar || exit 1

info "Creando los topics ${TOPIC} y ${TOPIC_ERRORES}"
crear_topic "$TOPIC" "$PARTICIONES" && crear_topic "$TOPIC_ERRORES" 1 || fallar "No se pudieron crear los topics."

info "Publicando act05-pagos.txt y act05-mezcla.txt con clave"
publicar "$PAGOS" && publicar "$MEZCLA" || fallar "No se pudieron publicar los datos."

total="$(eventos_en_topic "$TOPIC")"
info "El consumidor procesa los ${total} eventos"
# Confirma de a uno, para no depender de cómo muere el proceso al detenerlo.
arrancar "$TMP/consumidor.txt" --Aplicacion:DemoraMs=0 --Aplicacion:ConfirmarCada=1; c=$PID_APP
esperar_valor leidos_y_lag "$total 0" 60 || { cat "$TMP/consumidor.txt"; fallar "El grupo ${GRUPO} no llegó a lag 0."; }
detener "$c"
esperar_valor miembros_activos "0" 60 || fallar "El grupo ${GRUPO} sigue con consumidores conectados."

ok "ACT-05 restaurada en su estado final"
