#!/usr/bin/env bash
# Deja ACT-04 en su estado final, el mismo que comprueba verificar.sh, sin intervención.
# Parte de cero con preparar.sh, así que se puede repetir. Solo necesita las plantillas.
set -u
. "$(dirname "$0")/comun.sh"

TMP="$(mktemp -d)"
trap 'detener_todo; rm -rf "$TMP"' EXIT

bash "${ACT_DIR}/preparar.sh" || exit 1

info "Copiando las plantillas a mi-productor.json y mi-consumidor.json"
cp "${PLANTILLAS}/productor.json" "$MI_PRODUCTOR" && cp "${PLANTILLAS}/consumidor.json" "$MI_CONSUMIDOR" || fallar "No se pudieron copiar las plantillas."

info "Creando el topic ${TOPIC} con ${PARTICIONES} particiones"
crear_topic "$TOPIC" || fallar "No se pudo crear el topic ${TOPIC}."

info "El productor publica sin parar"
arrancar Productor "$TMP/productor.txt"; productor=$PID_APP
limite=$(( $(date +%s) + 60 ))
until [ "$(eventos_en_topic)" -ge 30 ]; do
  [ "$(date +%s)" -gt "$limite" ] && { cat "$TMP/productor.txt"; fallar "El productor no publicó en 60 s."; }
  sleep 1
done

info "Un grupo nuevo con earliest y otro con latest leen a la vez"
arrancar Consumidor "$MI_EARLIEST" "--Kafka:group.id=${GRUPO_EARLIEST}" --Kafka:auto.offset.reset=earliest --Aplicacion:Nombre=earliest; e=$PID_APP
arrancar Consumidor "$MI_LATEST" "--Kafka:group.id=${GRUPO_LATEST}" --Kafka:auto.offset.reset=latest --Aplicacion:Nombre=latest; l=$PID_APP
limite=$(( $(date +%s) + 60 ))
until [ "$(pagos_en "$MI_EARLIEST")" -ge 30 ] && [ "$(primeros_offsets "$MI_LATEST" | wc -w | tr -d ' ')" = "$PARTICIONES" ]; do
  [ "$(date +%s)" -gt "$limite" ] && { cat "$MI_EARLIEST" "$MI_LATEST"; fallar "Los consumidores de R8 no leyeron en 60 s."; }
  sleep 1
done
# Más que la confirmación automática, que es cada 5 s, por si el proceso muere de golpe.
sleep 7
detener "$e"; detener "$l"

info "Se detiene el productor y el grupo ${GRUPO} lee todo"
detener "$productor"
total="$(eventos_en_topic)"
arrancar Consumidor "$TMP/consumidor.txt" --Aplicacion:Nombre=c1; c=$PID_APP
esperar_valor leidos_y_lag "$total 0" 60 || { cat "$TMP/consumidor.txt"; fallar "El grupo ${GRUPO} no llegó a lag 0."; }
detener "$c"
esperar_valor miembros_activos "0" 60 || fallar "El grupo ${GRUPO} sigue con consumidores conectados."

ok "ACT-04 restaurada en su estado final"
