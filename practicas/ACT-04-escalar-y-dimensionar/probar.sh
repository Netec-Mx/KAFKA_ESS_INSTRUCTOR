#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R10 de ACT-04 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide.
# Empieza con preparar.sh, así que todo lo que hay en el topic lo produjo esta corrida.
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
si_no() { if "$@"; then echo si; else echo no; fi; }

# Asignaciones y entregas que imprimió un consumidor, en orden. "R0,1,2 E0,1,2 R0,1".
cambios() {
  sin_cr < "$TMP/$1.txt" | LC_ALL=C sed -n "s/^$1 \[INFO\] \([REP]\)[a-z]* particiones \(.*\)$/\1\2/p" | tr -d ' ' \
    | tr '\n' ' ' | sed 's/ $//'
}
# Última asignación de un consumidor, por ejemplo "0,1".
asignadas() { cambios "$1" | tr ' ' '\n' | grep '^R' | tail -1 | cut -c2-; }
# Las particiones que tienen ahora los consumidores indicados, juntas y en orden.
juntas() { for c in "$@"; do asignadas "$c"; done | tr ',' '\n' | sort -n | tr '\n' ' ' | sed 's/ $//'; }
recibidas() { cambios "$1" | tr ' ' '\n' | grep -c '^R'; }
# Espera a que el consumidor imprima su asignación número $2.
esperar_recibidas() { n=0; until [ "$(recibidas "$1")" -ge "$2" ] || [ "$n" -gt 90 ]; do n=$((n + 1)); sleep 1; done; }

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
echo

info "R1. Crear ${TOPIC} con ${PARTICIONES} particiones y copiar las plantillas"
crear_topic "$TOPIC"
comparar_valor "R1. Particiones de ${TOPIC}" "$PARTICIONES" "$(particiones_de "$TOPIC")"
cp "${PLANTILLAS}/productor.json" "$MI_PRODUCTOR"
cp "${PLANTILLAS}/consumidor.json" "$MI_CONSUMIDOR"

info "R2. El productor publica sin parar"
arrancar Productor "$TMP/productor.txt"; productor=$PID_APP
esperar_valor particiones_con_eventos "$PARTICIONES" 30 || true
comparar_valor "R2. Particiones con pagos" "$PARTICIONES" "$(particiones_con_eventos)"
comparar_valor "R2. El topic sigue creciendo" "si" "$(si_no topic_crece)"

info "R3. Arranca c1"
arrancar Consumidor "$TMP/c1.txt" --Aplicacion:Nombre=c1; c1=$PID_APP
esperar_valor reparto_del_grupo "3" 60 || true
comparar_valor "R3. Particiones de cada consumidor según la CLI" "3" "$(reparto_del_grupo)"
comparar_valor "R3. Lo que imprime c1" "R0,1,2" "$(cambios c1)"

info "R4. Arranca c2"
arrancar Consumidor "$TMP/c2.txt" --Aplicacion:Nombre=c2; c2=$PID_APP
esperar_valor reparto_del_grupo "1 2" 60 || true
esperar_recibidas c1 2; esperar_recibidas c2 1
comparar_valor "R4. Particiones de cada consumidor según la CLI" "1 2" "$(reparto_del_grupo)"
comparar_valor "R4. c1 entrega todo antes de recibir de nuevo" "R0,1,2 E0,1,2" "$(cambios c1 | cut -d' ' -f1,2)"
comparar_valor "R4. c1 y c2 cubren las particiones" "0 1 2" "$(juntas c1 c2)"

info "R5. Arranca c3"
arrancar Consumidor "$TMP/c3.txt" --Aplicacion:Nombre=c3; c3=$PID_APP
esperar_valor reparto_del_grupo "1 1 1" 60 || true
esperar_recibidas c1 3; esperar_recibidas c2 2; esperar_recibidas c3 1
comparar_valor "R5. Ninguno queda sin partición según la CLI" "1 1 1" "$(reparto_del_grupo)"
comparar_valor "R5. c1, c2 y c3 cubren las particiones" "0 1 2" "$(juntas c1 c2 c3)"

info "R6. Se detiene c2 en orden"
r1=$(recibidas c1); t0=$(date +%s)
detener "$c2"
esperar_recibidas c1 $((r1 + 1))
t6=$(( $(date +%s) - t0 ))
esperar_valor reparto_del_grupo "1 2" 60 || true
comparar_valor "R6. Particiones de cada consumidor según la CLI" "1 2" "$(reparto_del_grupo)"
comparar_valor "R6. c1 y c3 cubren las particiones" "0 1 2" "$(juntas c1 c3)"
info "R6. El grupo repartió de nuevo en ${t6} s"

info "R7. Se mata c3 con kill -9"
r1=$(recibidas c1); t0=$(date +%s)
matar "$c3"
esperar_recibidas c1 $((r1 + 1))
t7=$(( $(date +%s) - t0 ))
esperar_valor reparto_del_grupo "3" 60 || true
comparar_valor "R7. Particiones de c1 según la CLI" "3" "$(reparto_del_grupo)"
comparar_valor "R7. c1 cubre las particiones" "0 1 2" "$(juntas c1)"
info "R7. El grupo repartió de nuevo en ${t7} s"
# El cierre en orden avisa al grupo. El abrupto espera session.timeout.ms, 10 s en la plantilla.
comparar_valor "R6. c2 cerró en orden" "1" "$(grep -c 'Consumidor cerrado' "$TMP/c2.txt")"
comparar_valor "R6 y R7. El cierre en orden reparte antes que el abrupto" "si" "$(si_no [ "$t6" -lt "$t7" ])"
comparar_valor "R7. La espera es la de session.timeout.ms, de 7 a 20 s" "si" "$(si_no [ "$t7" -ge 7 -a "$t7" -le 20 ])"

info "R8. Un grupo nuevo con earliest y otro con latest"
fin_por_particion > "$TMP/fin-r8.txt"
arrancar Consumidor "$MI_EARLIEST" "--Kafka:group.id=${GRUPO_EARLIEST}" --Kafka:auto.offset.reset=earliest --Aplicacion:Nombre=earliest; e=$PID_APP
arrancar Consumidor "$MI_LATEST" "--Kafka:group.id=${GRUPO_LATEST}" --Kafka:auto.offset.reset=latest --Aplicacion:Nombre=latest; l=$PID_APP
limite=$(( $(date +%s) + 60 ))
until [ "$(primeros_offsets "$MI_EARLIEST" | wc -w | tr -d ' ')" = "$PARTICIONES" ] && [ "$(primeros_offsets "$MI_LATEST" | wc -w | tr -d ' ')" = "$PARTICIONES" ] || [ "$(date +%s)" -gt "$limite" ]; do sleep 1; done
sleep 7
detener "$e"; detener "$l"
comparar_valor "R8. Con earliest, primer offset de cada partición" "0:0 1:0 2:0" "$(primeros_offsets "$MI_EARLIEST")"
anteriores="$(primeros_offsets "$MI_LATEST" | tr ' :' '\n ' | awk 'NR==FNR {fin[$1]=$2; next} $2<fin[$1] {n++} END {print n+0}' "$TMP/fin-r8.txt" -)"
comparar_valor "R8. Particiones que latest leyó" "$PARTICIONES" "$(primeros_offsets "$MI_LATEST" | wc -w | tr -d ' ')"
comparar_valor "R8. Particiones donde latest leyó pagos anteriores a su arranque" "0" "$anteriores"
info "R8. Fin del topic antes de arrancar $(awk '{printf "%s%s:%s", (NR>1?" ":""), $1, $2}' "$TMP/fin-r8.txt"), latest empezó en $(primeros_offsets "$MI_LATEST")"

info "R9. Un solo consumidor con DemoraMs 50 y el productor con IntervaloMs 200 y después 20"
detener "$c1"
detener "$productor"
comparar_valor "R9. El productor dice cuántos pagos entregó al detenerse" "[OK] $(eventos_en_topic) pagos entregados" \
  "$(tail -1 "$TMP/productor.txt" | sin_cr)"
esperar_valor miembros_activos "0" 60 || true
arrancar Consumidor "$TMP/c4.txt" --Aplicacion:Nombre=c4 --Aplicacion:DemoraMs=50; c4=$PID_APP
esperar_valor reparto_del_grupo "3" 60 || true
arrancar Productor "$TMP/productor2.txt"; productor=$PID_APP
sleep 7; l1="$(lag)"; sleep 20; l2="$(lag)"
# El lag oscila por la confirmación automática cada 5 s, unos 25 pagos a 5 por segundo.
comparar_valor "R9. Con IntervaloMs 200 el lag se mueve menos de 50 pagos en 20 s" "si" "$(si_no [ "$((l2 - l1))" -lt 50 -a "$((l1 - l2))" -lt 50 ])"
info "R9. Con IntervaloMs 200, lag ${l1} y ${l2} con 20 s entre las dos lecturas"
detener "$productor"
arrancar Productor "$TMP/productor3.txt" --Aplicacion:IntervaloMs=20; productor=$PID_APP
sleep 7; l1="$(lag)"; sleep 20; l2="$(lag)"
comparar_valor "R9. Con IntervaloMs 20 el lag crece más de 100 pagos en 20 s" "si" "$(si_no [ "$((l2 - l1))" -gt 100 ])"
info "R9. Con IntervaloMs 20, lag ${l1} y ${l2} con 20 s entre las dos lecturas"

info "R10. Se detiene el productor y un consumidor sin demora deja el grupo al día"
detener "$productor"; detener "$c4"
esperar_valor miembros_activos "0" 60 || true
arrancar Consumidor "$TMP/c5.txt" --Aplicacion:Nombre=c5; c5=$PID_APP
total="$(eventos_en_topic)"
esperar_valor leidos_y_lag "$total 0" 60 || true
detener "$c5"
esperar_valor miembros_activos "0" 60 || true
comparar_valor "R10. Confirmados y lag del grupo" "$total 0" "$(leidos_y_lag)"
# El nombre va en todas las líneas.
comparar_valor "Líneas de c1 sin su nombre al inicio" "0" "$(grep -vc '^c1 ' "$TMP/c1.txt")"
comparar_valor "Líneas de c5 sin su nombre al inicio" "0" "$(grep -vc '^c5 ' "$TMP/c5.txt")"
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
