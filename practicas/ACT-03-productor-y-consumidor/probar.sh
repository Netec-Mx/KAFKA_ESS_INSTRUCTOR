#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R8 de ACT-03 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide. R9 no cambia nada en
# Kafka y su evidencia está en el recorrido del instructor.
# Empieza con preparar.sh, así que todo lo que hay en los topics lo produjo esta corrida.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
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

# Lo que haría el alumno al completar un valor de su archivo. $1 archivo, $2 propiedad, $3 valor.
completar() {
  sed "s|\(\"$2\": \)\"[^\"]*\"|\1\"$3\"|" "$1" > "$TMP/editado.json" && cat "$TMP/editado.json" > "$1"
}

# Reparto según el propio productor, con el mismo formato de reparto_de_claves.
reparto_informado() {
  sin_cr < "$1" | LC_ALL=C sed -n 's/^\[OK\] Entregado cuenta=\([^ ]*\) partici[^=]*=\([0-9]*\) .*/\1:\2/p' \
    | sort | uniq -c | awk '{printf "%s%s:%s", (NR>1 ? " " : ""), $2, $1} END {print ""}'
}

publicar() { salida="$1"; shift; productor "$@" > "$salida" 2>&1; CODIGO=$?; }

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
echo

info "R1. Crear ${TOPIC} con ${PARTICIONES} particiones y copiar las plantillas"
crear_topic "$TOPIC"
comparar_valor "R1. Particiones de ${TOPIC}" "$PARTICIONES" "$(particiones_de "$TOPIC")"
cp "${PLANTILLAS}/productor.json" "$MI_PRODUCTOR"
cp "${PLANTILLAS}/consumidor.json" "$MI_CONSUMIDOR"

info "R2. El productor sin completar nada"
publicar "$TMP/r2.txt"
comparar_valor "R2. Errores que informa" "[ERROR] Falta completar Kafka:bootstrap.servers;[ERROR] Falta completar Kafka:partitioner;" "$(sin_cr < "$TMP/r2.txt" | tr '\n' ';')"
comparar_valor "R2. Código de salida" "2" "$CODIGO"
comparar_valor "R2. Pagos en ${TOPIC}" "0" "$(eventos_en_topic "$TOPIC")"

info "R3. Con bootstrap.servers y group.id completos y partitioner vacío"
completar "$MI_PRODUCTOR" "bootstrap.servers" "$BOOTSTRAP"
completar "$MI_PRODUCTOR" "partitioner" ""
completar "$MI_CONSUMIDOR" "bootstrap.servers" "$BOOTSTRAP"
completar "$MI_CONSUMIDOR" "group.id" "$GRUPO"
publicar "$TMP/r3.txt"
comparar_valor "R3. Código de salida" "0" "$CODIGO"
# consistent_random usa CRC32 de la clave, que es determinista.
comparar_valor "R3. Partición y pagos de cada cuenta según el productor" "CTA-1001:2:3 CTA-1002:0:3 CTA-1010:0:3" "$(reparto_informado "$TMP/r3.txt")"
comparar_valor "R3. Los mismos datos leídos del topic" "$(reparto_informado "$TMP/r3.txt")" "$(reparto_de_claves "$TOPIC")"

info "R4. Un pago de CTA-1001 por la CLI"
echo 'CTA-1001|{"id":"a0300000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":10000.00,"moneda":"COP","fecha":"2026-11-27T10:00:00-05:00"}' \
  | kcp --topic "$TOPIC" --reader-property parse.key=true --reader-property "key.separator=${SEPARADOR}" 2>/dev/null
comparar_valor "R4. CTA-1001 queda en dos particiones, 1 por la CLI y 2 por .NET" "CTA-1001:1:1 CTA-1001:2:3" \
  "$(reparto_de_claves "$TOPIC" | tr ' ' '\n' | grep '^CTA-1001:' | tr '\n' ' ' | sed 's/ $//')"
leidas="$(kcc --topic "$TOPIC" --group "$GRUPO_LECTURA" --from-beginning --command-property enable.auto.commit=false \
  --formatter-property print.partition=true --formatter-property print.key=true --max-messages 10 --timeout-ms 30000 2>/dev/null \
  | sin_cr | awk -F'\t' '$2=="CTA-1001" {print $1}' | sort | uniq -c | awk '{printf "%s%s x%s", (NR>1 ? " " : ""), $2, $1}')"
comparar_valor "R4. La lectura del alumno muestra lo mismo" "Partition:1 x1 Partition:2 x3" "$leidas"

info "R5. Borrar y recrear ${TOPIC}, completar partitioner y publicar de nuevo"
borrar_topic "$TOPIC"
crear_topic "$TOPIC"
completar "$MI_PRODUCTOR" "partitioner" "murmur2_random"
publicar "$TMP/r5.txt"
comparar_valor "R5. Código de salida" "0" "$CODIGO"
comparar_valor "R5. Partición y pagos de cada cuenta según el productor" "$MAPA_CLI" "$(reparto_informado "$TMP/r5.txt")"
comparar_valor "R5. Los mismos datos leídos del topic" "$MAPA_CLI" "$(reparto_de_claves "$TOPIC")"

info "R6. El consumidor .NET procesa los ${ESPERADOS} y se detiene"
consumir_y_detener "$ESPERADOS" "$TMP/r6.txt"
publicados="$(sin_cr < "$TMP/r5.txt" | LC_ALL=C sed -n 's/^\[OK\] Entregado cuenta=\([^ ]*\) partici[^=]*=\([0-9]*\) offset=\([0-9]*\).*/\1 \2 \3/p' | sort)"
consumidos="$(sin_cr < "$TMP/r6.txt" | LC_ALL=C sed -n 's/^\[OK\] partici[^=]*=\([0-9]*\) offset=\([0-9]*\) clave=\([^ ]*\) .*/\3 \1 \2/p' | sort)"
comparar_valor "R6. Cuenta, partición y offset de cada pago consumido" "$(echo "$publicados" | tr '\n' ';')" "$(echo "$consumidos" | tr '\n' ';')"

info "R7. El grupo ${GRUPO} con lag 0"
n=0; until [ "$(miembros_activos)" = "0" ] || [ "$n" -gt 60 ]; do n=$((n + 1)); sleep 1; done
comparar_valor "R7. Consumidores conectados" "0" "$(miembros_activos)"
comparar_valor "R7. Confirmados y lag del grupo" "$ESPERADOS 0" "$(leidos_y_lag)"

info "R8. acks 1 con la idempotencia activa y sin ella, sobre ${TOPIC_ACKS}"
crear_topic "$TOPIC_ACKS"
publicar "$TMP/r8.txt" "--Aplicacion:Topic=${TOPIC_ACKS}" --Kafka:acks=1
comparar_valor "R8. Toda la salida con idempotencia" '[ERROR] `acks` must be set to `all` when `enable.idempotence` is true' \
  "$(sin_cr < "$TMP/r8.txt")"
comparar_valor "R8. El código de salida no es 0" "si" "$([ "$CODIGO" -ne 0 ] && echo si || echo no)"
comparar_valor "R8. Pagos en ${TOPIC_ACKS}" "0" "$(eventos_en_topic "$TOPIC_ACKS")"
publicar "$TMP/r8b.txt" "--Aplicacion:Topic=${TOPIC_ACKS}" --Kafka:acks=1 --Kafka:enable.idempotence=false
comparar_valor "R8. Código de salida sin idempotencia" "0" "$CODIGO"
comparar_valor "R8. Pagos en ${TOPIC_ACKS} sin idempotencia" "$ESPERADOS" "$(eventos_en_topic "$TOPIC_ACKS")"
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
