#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R6 de ACT-06 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide.
# Empieza con preparar.sh, así que todo lo que hay en los topics lo produjo esta corrida.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
TOPIC_INEXISTENTE="pagos-atc06"
TMP="$(mktemp -d)"
trap 'detener_todo; rm -rf "$TMP"' EXIT

comparar_valor() {
  descripcion="$1"; esperado="$2"; obtenido="$3"
  if [ "$esperado" = "$obtenido" ]; then
    ok "${descripcion}. ${obtenido}"
  else
    error "${descripcion}. Se esperaba ${esperado} y se obtuvo ${obtenido}"
    fallos=$((fallos + 1))
  fi
}
si_no() { if "$@"; then echo si; else echo no; fi; }

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
sin_cr < "$LEGADO" | grep . > "$TMP/legado.txt"
n_legado=$(grep -c . "$TMP/legado.txt")
n_net="$(esperados_net | grep -c .)"
total=$((n_net + n_legado))
echo

info "R1. Crear los topics, copiar las plantillas y publicar con el productor .NET"
crear_topic "$TOPIC"; crear_topic "$TOPIC_ERRORES"
comparar_valor "R1. Particiones de ${TOPIC} y ${TOPIC_ERRORES}" "$PARTICIONES $PARTICIONES" "$(particiones_de "$TOPIC") $(particiones_de "$TOPIC_ERRORES")"
cp "${PLANTILLAS}/productor.json" "$MI_PRODUCTOR"
cp "${PLANTILLAS}/consumidor.json" "$MI_CONSUMIDOR"
publicar_net "$TMP/productor.txt"
comparar_valor "R1. Código de salida del productor" "0" "$CODIGO"
leer_topic "$TOPIC" > "$TMP/r1.txt"
comparar_valor "R1. Pagos del productor, los que fija la semilla" "$(esperados_net | sort | una_linea)" "$(net_en_topic "$TMP/r1.txt" | sort | una_linea)"
# Partición que murmur2 asigna a cada cuenta con 3 particiones.
comparar_valor "R1. Partición de cada cuenta" "CTA-1001 net=1 legado=;CTA-1002 net=0 legado=;CTA-1010 net=2 legado=" "$(particiones_por_camino "$TMP/r1.txt" | una_linea)"

info "R2. Un pago de prueba en formato text"
crear_topic "$TOPIC_PRUEBA"
r="$(publicar_prueba "$FORMATO_TEXT")"
comparar_valor "R2. Respuesta del Bridge" '{"offsets":[{"partition":1,"offset":0}]}' "$r"

info "R3. El mismo pago en formato json"
r="$(publicar_prueba "$FORMATO_JSON")"
comparar_valor "R3. Respuesta del Bridge" '{"offsets":[{"partition":2,"offset":0}]}' "$r"
leer_topic "$TOPIC_PRUEBA" > "$TMP/prueba.txt"
comparar_valor "R3. Claves y particiones según la CLI" "1|${CUENTA_PRUEBA};2|\"${CUENTA_PRUEBA}\"" "$(cut -d'|' -f1,2 "$TMP/prueba.txt" | una_linea)"
comparar_valor "R3. El valor en formato json también queda entre comillas" "si" "$(si_no grep -q '^2|"CTA-1001"|"{.*}"$' "$TMP/prueba.txt")"

info "R4. legado.sh publica en ${TOPIC}"
bash "${ACT_DIR}/legado.sh" "$TOPIC" > "$TMP/legado-salida.txt" 2>&1
comparar_valor "R4. Código de salida de legado.sh" "0" "$?"
leer_topic "$TOPIC" > "$TMP/topic.txt"
comparar_valor "R4. Eventos en ${TOPIC}" "$total" "$(grep -c . "$TMP/topic.txt")"
comparar_valor "R4. Pagos del legado, tal como están en el archivo" "$(sort "$TMP/legado.txt" | una_linea)" "$(legado_en_topic "$TMP/topic.txt" | sort | una_linea)"
# Cada pago con la partición y el offset que informó legado.sh, contra los offsets del topic.
awk -F'|' '{print $2, "partición=" $1, "offset=" (n[$1]++ + 0)}' "$TMP/topic.txt" | sort > "$TMP/r4-topic.txt"
comparar_valor "R4. Partición y offset que informa legado.sh existen en el topic con esa cuenta" "$n_legado" \
  "$(sed -n 's/^\[OK\] \(CTA-[0-9]* partición=[0-9]* offset=[0-9]*\)$/\1/p' "$TMP/legado-salida.txt" | sort | comm -12 - "$TMP/r4-topic.txt" | grep -c .)"

info "R4. legado.sh se detiene si el Bridge no responde o responde con error"
BRIDGE_URL="http://127.0.0.1:9" bash "${ACT_DIR}/legado.sh" "$TOPIC" > "$TMP/e1.txt" 2>&1
comparar_valor "R4. Sin Bridge, código de salida y errores" "1 1" "$? $(grep -c '^\[ERROR\] El Bridge no responde' "$TMP/e1.txt")"
bash "${ACT_DIR}/legado.sh" 'nombre*invalido' > "$TMP/e2.txt" 2>&1
comparar_valor "R4. Nombre inválido, código de salida y error" "1 HTTP 200. Código 500, Invalid topics: [nombre*invalido]. Pagos publicados antes del error, 0." \
  "$? $(sed -n 's/^\[ERROR\] El Bridge responde con error al pago de CTA-[0-9]*\. //p' "$TMP/e2.txt")"
bash "${ACT_DIR}/legado.sh" "$TOPIC_INEXISTENTE" > "$TMP/e3.txt" 2>&1
comparar_valor "R4. Topic que no existe, código de salida y error" "1 HTTP 200. Código 404, Topic ${TOPIC_INEXISTENTE} not present in metadata after 5000 ms. Pagos publicados antes del error, 0." \
  "$? $(sed -n 's/^\[ERROR\] El Bridge responde con error al pago de CTA-[0-9]*\. //p' "$TMP/e3.txt")"
comparar_valor "R4. ${TOPIC_INEXISTENTE} no se creó" "no" "$(si_no topic_existe "$TOPIC_INEXISTENTE")"
comparar_valor "R4. Eventos en ${TOPIC} después de los tres errores" "$total" "$(eventos_en_topic "$TOPIC")"

info "R5. Cada cuenta en la misma partición por los dos caminos"
comparar_valor "R5. Partición de cada cuenta por camino" "CTA-1001 net=1 legado=1;CTA-1002 net=0 legado=0;CTA-1010 net=2 legado=2" "$(particiones_por_camino "$TMP/topic.txt" | una_linea)"
leidas="$(kcc --topic "$TOPIC" --group "$GRUPO_LECTURA" --from-beginning --command-property enable.auto.commit=false \
  --formatter-property print.partition=true --formatter-property print.key=true --max-messages "$total" --timeout-ms 30000 2>/dev/null \
  | sin_cr | awk -F'\t' '{print $2, $1}' | sort | uniq -c | awk '{printf "%s%s %s x%s", (NR>1 ? ";" : ""), $2, $3, $1}')"
comparar_valor "R5. La lectura del alumno" "CTA-1001 Partition:1 x5;CTA-1002 Partition:0 x5;CTA-1010 Partition:2 x5" "$leidas"

info "R6. El consumidor de saldos procesa los ${total} pagos"
esperados > "$TMP/esperados.txt"
arrancar "$TMP/consumidor.txt"; c=$PID_APP
esperar_valor leidos_y_lag "$total 0" 60 || true
detener "$c"
esperar_valor miembros_activos "0" 60 || true
comparar_valor "R6. Confirmados y lag del grupo" "$total 0" "$(leidos_y_lag)"
comparar_valor "R6. Saldos iguales a los esperados" "$(awk '{print $2, $3}' "$TMP/esperados.txt" | sumar | una_linea)" "$(saldos_reales | una_linea)"
comparar_valor "R6. Cada pago aplicado una sola vez" "$(awk '{print $1}' "$TMP/esperados.txt" | sort | una_linea)" "$(ids_aplicados | sort | una_linea)"
comparar_valor "R6. Pagos aplicados" "$total" "$(cuantos_aplicados)"
comparar_valor "R6. Eventos en ${TOPIC_ERRORES}" "0" "$(eventos_en_topic "$TOPIC_ERRORES")"
echo

info "verificar.sh sobre el estado final"
bash "${ACT_DIR}/verificar.sh" || fallos=$((fallos + 1))
echo

comparar_valor "Grupos console-consumer" "0" "$(kcg --list 2>/dev/null | sin_cr | grep -c '^console-consumer-')"
echo

duracion=$(( $(date +%s) - inicio ))
if [ "$fallos" -eq 0 ]; then
  ok "probar.sh en verde en ${duracion} s"
  exit 0
fi
error "probar.sh en rojo con ${fallos} falla(s), en ${duracion} s"
exit 1
