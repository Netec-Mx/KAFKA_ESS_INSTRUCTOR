#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R8 de ACT-01 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide.
# Empieza con preparar.sh, así que todo lo que hay en el topic lo produjo esta corrida.
set -u
. "$(dirname "$0")/comun.sh"

ESPERA_MS=10000
fallos=0
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# Compara dos listas de eventos sin importar el orden entre particiones.
comparar() {
  descripcion="$1"; esperado="$2"; obtenido="$3"
  if [ "$(sort "$esperado")" = "$(sort "$obtenido")" ]; then
    ok "${descripcion}. $(wc -l < "$obtenido" | tr -d ' ') eventos, iguales a los esperados"
  else
    error "${descripcion}. Se esperaban $(wc -l < "$esperado" | tr -d ' ') eventos y llegaron $(wc -l < "$obtenido" | tr -d ' ')"
    echo "        Esperados"; sed 's/^/          /' "$esperado"
    echo "        Obtenidos"; sed 's/^/          /' "$obtenido"
    fallos=$((fallos + 1))
  fi
}

comparar_valor() {
  descripcion="$1"; esperado="$2"; obtenido="$3"
  if [ "$esperado" = "$obtenido" ]; then
    ok "${descripcion}. ${obtenido}"
  else
    error "${descripcion}. Se esperaba ${esperado} y se obtuvo ${obtenido}"
    fallos=$((fallos + 1))
  fi
}

# Solo la salida estándar trae los eventos. Los avisos de la CLI van a la salida de error.
consumir() { salida="$1"; shift; kcc --topic "$TOPIC" "$@" 2>/dev/null | sin_cr > "$salida"; }

# Espera a que el grupo tenga un consumidor con las particiones asignadas.
esperar_asignacion() {
  n=0
  until kcg --describe --group "$1" --members 2>/dev/null | sin_cr | awk -v g="$1" -v p="$PARTICIONES" '$1==g && $5==p {f=1} END {exit !f}'; do
    n=$((n + 1)); [ "$n" -gt 30 ] && return 1
    sleep 1
  done
}

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
cat "$PAGOS" "$PAGOS_TARDE" > "$TMP/todos.txt"
: > "$TMP/vacio.txt"
echo

info "R1. Crear el topic ${TOPIC} con ${PARTICIONES} particiones"
kt --create --topic "$TOPIC" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null 2>&1
comparar_valor "R1. Particiones del topic" "$PARTICIONES" \
  "$(kt --describe --topic "$TOPIC" 2>/dev/null | sin_cr | grep -c "Partition: ")"

info "R2. Publicar act01-pagos.txt desde el archivo"
kcp --topic "$TOPIC" < "$PAGOS" 2>/dev/null
comparar_valor "R2. Eventos en el topic" "6" "$(eventos_en_topic)"

info "R3. contabilidad y antifraude leen desde el principio, a la vez"
consumir "$TMP/r3-contabilidad.txt" --group contabilidad --from-beginning --max-messages 6 --timeout-ms 30000 &
p1=$!
consumir "$TMP/r3-antifraude.txt" --group antifraude --from-beginning --max-messages 6 --timeout-ms 30000 &
p2=$!
wait $p1; wait $p2
comparar "R3. contabilidad recibe act01-pagos.txt" "$PAGOS" "$TMP/r3-contabilidad.txt"
comparar "R3. antifraude recibe act01-pagos.txt" "$PAGOS" "$TMP/r3-antifraude.txt"

info "R4. antifraude detenido. contabilidad activo recibe act01-pagos-tarde.txt"
consumir "$TMP/r4-contabilidad.txt" --group contabilidad --max-messages 3 --timeout-ms 30000 &
p1=$!
esperar_asignacion contabilidad || error "R4. contabilidad no recibió particiones en 30 s"
t0=$(date +%s)
kcp --topic "$TOPIC" < "$PAGOS_TARDE" 2>/dev/null
wait $p1
t=$(( $(date +%s) - t0 ))
comparar "R4. contabilidad recibe los 3 nuevos" "$PAGOS_TARDE" "$TMP/r4-contabilidad.txt"
if [ "$t" -le 15 ]; then ok "R4. Llegaron ${t} s después de publicar, contando el arranque del productor"; else error "R4. Tardaron ${t} s"; fallos=$((fallos + 1)); fi

info "R5. antifraude vuelve sin --from-beginning"
consumir "$TMP/r5-antifraude.txt" --group antifraude --timeout-ms "$ESPERA_MS"
comparar "R5. antifraude recibe solo los 3 que se perdió" "$PAGOS_TARDE" "$TMP/r5-antifraude.txt"

info "R6. contabilidad vuelve CON --from-beginning"
consumir "$TMP/r6-contabilidad.txt" --group contabilidad --from-beginning --timeout-ms "$ESPERA_MS"
comparar "R6. contabilidad no recibe nada" "$TMP/vacio.txt" "$TMP/r6-contabilidad.txt"
comparar_valor "R6. Offsets confirmados y lag de contabilidad" "9 0" "$(leidos_y_lag contabilidad)"

info "R7. auditoria lee desde el principio"
consumir "$TMP/r7-auditoria.txt" --group auditoria --from-beginning --timeout-ms "$ESPERA_MS"
comparar "R7. auditoria recibe los 9" "$TMP/todos.txt" "$TMP/r7-auditoria.txt"

info "R8. Los tres grupos con lag 0"
for g in $GRUPOS; do
  comparar_valor "R8. Offsets confirmados y lag de ${g}" "9 0" "$(leidos_y_lag "$g")"
done
echo

info "verificar.sh sobre el estado final"
bash "${ACT_DIR}/verificar.sh" || fallos=$((fallos + 1))
echo

duracion=$(( $(date +%s) - inicio ))
if [ "$fallos" -eq 0 ]; then
  ok "probar.sh en verde en ${duracion} s"
  exit 0
fi
error "probar.sh en rojo con ${fallos} falla(s), en ${duracion} s"
exit 1
