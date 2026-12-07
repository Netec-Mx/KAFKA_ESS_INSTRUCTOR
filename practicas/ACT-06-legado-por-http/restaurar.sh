#!/usr/bin/env bash
# Deja ACT-06 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, así que se puede repetir. Solo necesita las plantillas y
# el consumidor de ACT-05 completo.
set -u
. "$(dirname "$0")/comun.sh"

TMP="$(mktemp -d)"
trap 'detener_todo; rm -rf "$TMP"' EXIT

bash "${ACT_DIR}/preparar.sh" || exit 1

info "Copiando las plantillas a mi-productor.json y mi-consumidor.json"
cp "${PLANTILLAS}/productor.json" "$MI_PRODUCTOR" && cp "${PLANTILLAS}/consumidor.json" "$MI_CONSUMIDOR" || fallar "No se pudieron copiar las plantillas."

info "Creando los topics con ${PARTICIONES} particiones"
for t in $TOPICS; do crear_topic "$t" || fallar "No se pudo crear el topic ${t}."; done

info "El productor .NET publica sus pagos"
publicar_net "$TMP/productor.txt"
[ "$CODIGO" = "0" ] || { cat "$TMP/productor.txt"; fallar "El productor no publicó."; }

info "El pago de prueba, en formato text y en formato json"
publicar_prueba "$FORMATO_TEXT" >/dev/null && publicar_prueba "$FORMATO_JSON" >/dev/null || fallar "El Bridge no responde en ${BRIDGE}."

info "El legado publica por HTTP"
bash "${ACT_DIR}/legado.sh" "$TOPIC" || exit 1

total="$(eventos_en_topic "$TOPIC")"
info "El consumidor procesa los ${total} pagos"
# Confirma de a uno, para no depender de cómo muere el proceso al detenerlo.
arrancar "$TMP/consumidor.txt" --Aplicacion:ConfirmarCada=1; c=$PID_APP
esperar_valor leidos_y_lag "$total 0" 60 || { cat "$TMP/consumidor.txt"; fallar "El grupo ${GRUPO} no llegó a lag 0."; }
detener "$c"
esperar_valor miembros_activos "0" 60 || fallar "El grupo ${GRUPO} sigue con consumidores conectados."

ok "ACT-06 restaurada en su estado final"
