#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R9, con R5b, de ACT-02 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide.
# Empieza con preparar.sh, así que todo lo que hay en los topics lo produjo esta corrida.
# Los totales salen de contar los archivos de datos.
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

comparar() {
  descripcion="$1"; esperado="$2"; obtenido="$3"
  if [ "$(sort "$esperado")" = "$(sort "$obtenido")" ]; then
    ok "${descripcion}. $(wc -l < "$obtenido" | tr -d ' ') pagos, iguales a los esperados"
  else
    error "${descripcion}. Se esperaban $(wc -l < "$esperado" | tr -d ' ') pagos y llegaron $(wc -l < "$obtenido" | tr -d ' ')"
    fallos=$((fallos + 1))
  fi
}

# Espera hasta que la función dé el valor pedido, como máximo $3 segundos.
esperar_valor() {
  funcion="$1"; valor="$2"; max="$3"; n=0
  until [ "$($funcion)" = "$valor" ]; do
    n=$((n + 1)); [ "$n" -gt "$max" ] && return 1
    sleep 1
  done
}

# Arranca un consumidor del grupo en segundo plano. Sin tubería, para que el PID sea el de java.
# Con --from-beginning, porque el grupo es nuevo y sin offsets empezaría por el final.
arrancar_consumidor() {
  en_fondo "${CLI}/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --group "$GRUPO" --from-beginning \
    --command-property client.id="act02-$$-$1" > "$TMP/consumidor-$1.txt" 2>/dev/null
  une_a "$GRUPO" "act02-$$-$1"
  eval "PID_$1=$PID_APP"
}

detener_consumidor() {
  eval "p=\$PID_$1"
  detener "$p"
}

# Pagos impresos por un consumidor y por los cuatro.
lineas_de() { grep -c '^{' "$TMP/consumidor-$1.txt"; }
lineas_de_todos() { cat "$TMP"/consumidor-[1-4].txt | grep -c '^{'; }

# Lectura de R2, la misma que hace el alumno. Deja "partición<TAB>clave<TAB>valor".
leer_r2() {
  kcc --topic "$TOPIC" --group "$GRUPO_LECTURA" --from-beginning --command-property enable.auto.commit=false \
    --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true \
    --max-messages "$n_clave" --timeout-ms 30000 2>/dev/null | sin_cr \
    | awk -F'\t' '{sub(/^Partition:/, "", $1); print $1 "\t" $3 "\t" $4}'
}

# Particiones asignadas que tienen eventos, una por miembro distinto.
miembros_con_trabajo() {
  kcg --describe --group "$GRUPO" 2>/dev/null | sin_cr | awk -v t="$TOPIC" '$2==t && $5>0 && $7!="-" {m[$7]=1} END {n=0; for (k in m) n++; print n}'
}

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
n_clave=$(sin_cr < "$CON_CLAVE" | grep -c .)
n_durante=$(sin_cr < "$CON_CLAVE_DURANTE" | grep -c .)
n_tarde=$(sin_cr < "$CON_CLAVE_TARDE" | grep -c .)
n_sin=$(sin_cr < "$SIN_CLAVE" | grep -c .)
n_cuentas=$(sin_cr < "$CON_CLAVE" | cut -d"$SEPARADOR" -f1 | sort -u | grep -c .)
n_antes=$((n_clave + n_durante))
total=$((n_antes + n_tarde))
echo

info "R1. Crear ${TOPIC} con ${PARTICIONES} particiones y publicar act02-con-clave.txt con clave"
kt --create --topic "$TOPIC" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null 2>&1
comparar_valor "R1. Particiones de ${TOPIC}" "$PARTICIONES" "$(particiones_de "$TOPIC")"
publicar_con_clave "$CON_CLAVE" 2>/dev/null
comparar_valor "R1. Pagos en ${TOPIC}" "$n_clave" "$(eventos_en_topic "$TOPIC")"
comparar_valor "R1. Particiones con pagos" "$PARTICIONES" "$(particiones_con_eventos "$TOPIC")"

info "R2. Leer con partición, offset y clave, con el grupo ${GRUPO_LECTURA}"
leer_r2 > "$TMP/r2.txt"
comparar_valor "R2. Resumen por cuenta" "$(resumen_esperado "$CON_CLAVE" | tr '\n' ';')" "$(resumen_por_cuenta < "$TMP/r2.txt" | tr '\n' ';')"
# El particionador murmur2 de la CLI es determinista. Con 3 particiones estas son las de cada cuenta.
awk -F'\t' '{print $2, $1}' "$TMP/r2.txt" | sort -u > "$TMP/mapa.txt"
comparar_valor "R2. Partición de cada cuenta" "CTA-1001:1 CTA-1002:0 CTA-1003:1 CTA-1004:0 CTA-1010:2" \
  "$(awk '{print $1 ":" $2}' "$TMP/mapa.txt" | tr '\n' ' ' | sed 's/ $//')"
comparar_valor "R2. Una segunda lectura con el mismo grupo trae todo otra vez" "$n_clave" "$(leer_r2 | grep -c .)"

info "R3. Crear ${TOPIC_SC} y publicar act02-sin-clave.txt sin clave"
publicar_sin_clave() {
  kt --create --topic "$TOPIC_SC" --partitions "$PARTICIONES" --replication-factor 1 >/dev/null 2>&1
  kcp --topic "$TOPIC_SC" < "$SIN_CLAVE" 2>/dev/null
}
publicar_sin_clave
# Sin clave el reparto es al azar y alguna vez todo cae en una partición. Se repite una sola vez.
if [ "$(eventos_en_topic "$TOPIC_SC")" = "$n_sin" ] && [ "$(particiones_con_eventos "$TOPIC_SC")" = "1" ]; then
  info "R3. Los ${n_sin} pagos sin clave cayeron en una sola partición, por azar. Se borra ${TOPIC_SC} y se repite R3"
  borrar_topic "$TOPIC_SC"
  publicar_sin_clave
fi
comparar_valor "R3. Pagos en ${TOPIC_SC}" "$n_sin" "$(eventos_en_topic "$TOPIC_SC")"
contar_tramos > "$TMP/tramos.txt"
comparar_valor "R3. La línea de tramos suma todos los pagos" "$n_sin" "$(awk '{s += $(NF-1)} END {print s+0}' "$TMP/tramos.txt")"
con="$(particiones_con_eventos "$TOPIC_SC")"
if [ "$con" -gt 1 ]; then
  ok "R3. Los pagos sin clave quedaron en ${con} particiones, en $(grep -c . "$TMP/tramos.txt") tramos"
else
  error "R3. Los ${n_sin} pagos sin clave cayeron en una sola partición"; fallos=$((fallos + 1))
fi
sed 's/^/        /' "$TMP/tramos.txt"

info "R4. Un consumidor del grupo ${GRUPO}"
arrancar_consumidor 1
esperar_valor reparto_del_grupo "3" 60 || true
comparar_valor "R4. Particiones de cada consumidor" "3" "$(reparto_del_grupo)"

info "R5. Se suma el segundo, después el tercero y el cuarto"
arrancar_consumidor 2
esperar_valor reparto_del_grupo "1 2" 60 || true
comparar_valor "R5. Con 2 consumidores" "1 2" "$(reparto_del_grupo)"
arrancar_consumidor 3
arrancar_consumidor 4
esperar_valor reparto_del_grupo "0 1 1 1" 60 || true
comparar_valor "R5. Con 4 consumidores, uno queda sin partición" "0 1 1 1" "$(reparto_del_grupo)"
comparar_valor "R5. Consumidores con una partición que tiene pagos" "$PARTICIONES" "$(miembros_con_trabajo)"
cat "$TMP"/consumidor-*.txt | sin_cr > "$TMP/r5.txt"
cut -d"$SEPARADOR" -f2- "$CON_CLAVE" | sin_cr > "$TMP/valores-clave.txt"
comparar "R5. Entre los cuatro leyeron act02-con-clave.txt una sola vez" "$TMP/valores-clave.txt" "$TMP/r5.txt"

info "R5b. Con los cuatro conectados se publica act02-durante-r5.txt, un pago por cuenta"
for i in 1 2 3 4; do eval "ANTES_$i=$(lineas_de "$i")"; done
publicar_con_clave "$CON_CLAVE_DURANTE" 2>/dev/null
esperar_valor lineas_de_todos "$n_antes" 60 || true
# Una línea por consumidor con las cuentas que recibió, o "nada". El orden de los consumidores es al azar.
for i in 1 2 3 4; do
  eval "a=\$ANTES_$i"
  tail -n +$((a + 1)) "$TMP/consumidor-$i.txt" | sin_cr > "$TMP/r5b-$i.txt"
  c="$(sed -n 's/.*"cuenta":"\([^"]*\)".*/\1/p' "$TMP/r5b-$i.txt" | sort | tr '\n' ',' | sed 's/,$//')"
  echo "${c:-nada}"
done | sort > "$TMP/r5b-obtenido.txt"
# Cuentas del archivo agrupadas por la partición que tienen en R2, más el consumidor sin partición.
{ sin_cr < "$CON_CLAVE_DURANTE" | cut -d"$SEPARADOR" -f1 | sort | awk '
    NR==FNR {m[$1]=$2; next} {g[m[$1]] = (m[$1] in g) ? g[m[$1]] "," $1 : $1}
    END {for (p in g) print g[p]}' "$TMP/mapa.txt" -; echo nada; } | sort > "$TMP/r5b-esperado.txt"
comparar_valor "R5b. Cuentas que imprime cada consumidor" "$(tr '\n' ' ' < "$TMP/r5b-esperado.txt" | sed 's/ $//')" "$(tr '\n' ' ' < "$TMP/r5b-obtenido.txt" | sed 's/ $//')"
comparar_valor "R5b. Pagos en ${TOPIC}" "$n_antes" "$(eventos_en_topic "$TOPIC")"
cut -d"$SEPARADOR" -f2- "$CON_CLAVE_DURANTE" | sin_cr > "$TMP/valores-durante.txt"
cat "$TMP"/r5b-[1-4].txt > "$TMP/r5b.txt"
comparar "R5b. Entre los cuatro leyeron act02-durante-r5.txt una sola vez" "$TMP/valores-durante.txt" "$TMP/r5b.txt"

info "R6. Se detienen los cuatro y se publican ${n_tarde} pagos más con clave"
# Se espera la confirmación automática antes de detenerlos, para no depender de cómo muere el proceso.
esperar_valor leidos_y_lag "$n_antes 0" 30 || true
for i in 1 2 3 4; do detener_consumidor "$i"; done
esperar_valor miembros_activos "0" 60 || true
comparar_valor "R6. Consumidores conectados" "0" "$(miembros_activos)"
publicar_con_clave "$CON_CLAVE_TARDE" 2>/dev/null
# Lag esperado por partición, con las particiones de R2 y los pagos del archivo.
lag_esperado="$(sin_cr < "$CON_CLAVE_TARDE" | cut -d"$SEPARADOR" -f1 | awk -v p="$PARTICIONES" '
  NR==FNR {m[$1]=$2; next} {n[m[$1]]++}
  END {for (i = 0; i < p; i++) printf "%s%d:%d", (i ? " " : ""), i, n[i]; print ""}' "$TMP/mapa.txt" -)"
comparar_valor "R6. Lag por partición" "$lag_esperado" "$(lag_por_particion)"
comparar_valor "R6. Confirmados y lag del grupo" "$n_antes $n_tarde" "$(leidos_y_lag)"

info "R7. Reposicionar con un consumidor corriendo debe fallar"
arrancar_consumidor 5
esperar_valor reparto_del_grupo "3" 60 || true
kcg --reset-offsets --group "$GRUPO" --topic "$TOPIC" --to-earliest --execute > "$TMP/r7.txt" 2>&1
codigo=$?
# El estado que nombra el error depende del momento. Se vio Stable y PreparingRebalance.
estado="$(sin_cr < "$TMP/r7.txt" | sed -n "s/.*Assignments can only be reset if the group '${GRUPO}' is inactive, but the current state is \([A-Za-z]*\).*/\1/p")"
comparar_valor "R7. Kafka rechaza el reposicionamiento" "si" "$([ -n "$estado" ] && echo si || echo no)"
[ -n "$estado" ] && info "R7. El error informa el estado ${estado}"
esperar_valor leidos_y_lag "$total 0" 30 || true
comparar_valor "R7. El consumidor siguió leyendo y nada se reposicionó" "$total 0" "$(leidos_y_lag)"
comparar_valor "R7. Código de salida de la CLI aunque informó el error" "0" "$codigo"

info "R8. Detenido el consumidor, primero --dry-run y después --execute"
detener_consumidor 5
esperar_valor miembros_activos "0" 60 || true
kcg --reset-offsets --group "$GRUPO" --topic "$TOPIC" --to-earliest --dry-run > "$TMP/r8.txt" 2>&1
comparar_valor "R8. --dry-run muestra el nuevo offset de cada partición" "0:0 1:0 2:0" \
  "$(sin_cr < "$TMP/r8.txt" | awk -v t="$TOPIC" '$2==t {print $3 ":" $4}' | sort -n | tr '\n' ' ' | sed 's/ $//')"
comparar_valor "R8. --dry-run sin avisos de la CLI" "0" "$(sin_cr < "$TMP/r8.txt" | grep -c 'WARN')"
comparar_valor "R8. --dry-run no cambia nada" "$total 0" "$(leidos_y_lag)"
kcg --reset-offsets --group "$GRUPO" --topic "$TOPIC" --to-earliest --execute > "$TMP/r8x.txt" 2>&1
comparar_valor "R8. --execute sin avisos de la CLI" "0" "$(sin_cr < "$TMP/r8x.txt" | grep -c 'WARN')"
comparar_valor "R8. Con --execute el grupo vuelve al principio" "0 $total" "$(leidos_y_lag)"

info "R9. Un consumidor del grupo vuelve a leer todo"
kcc --topic "$TOPIC" --group "$GRUPO" --max-messages "$total" --timeout-ms 30000 2>/dev/null | sin_cr > "$TMP/r9.txt"
cat "$CON_CLAVE" "$CON_CLAVE_DURANTE" "$CON_CLAVE_TARDE" | cut -d"$SEPARADOR" -f2- | sin_cr > "$TMP/valores-todos.txt"
comparar "R9. Reprocesa los ${total} pagos" "$TMP/valores-todos.txt" "$TMP/r9.txt"
comparar_valor "R9. Confirmados y lag del grupo" "$total 0" "$(leidos_y_lag)"
echo

info "verificar.sh sobre el estado final"
bash "${ACT_DIR}/verificar.sh" || fallos=$((fallos + 1))
echo

info "Grupos de la práctica en el clúster"
kcg --list 2>/dev/null | sin_cr | sort > "$TMP/grupos.txt"
comparar_valor "Grupos console-consumer" "0" "$(grep -c '^console-consumer-' "$TMP/grupos.txt")"
echo

duracion=$(( $(date +%s) - inicio ))
if [ "$fallos" -eq 0 ]; then
  ok "probar.sh en verde en ${duracion} s"
  exit 0
fi
error "probar.sh en rojo con ${fallos} falla(s), en ${duracion} s"
exit 1
