#!/usr/bin/env bash
# Ejecuta el recorrido R1 a R7 de ACT-05 sin intervención y compara cada resultado
# con el valor esperado. Termina con código 0 si todo coincide.
# Empieza con preparar.sh, así que todo lo que hay en los topics lo produjo esta corrida.
# Los saldos esperados salen de los archivos de datos. Cambia Procesador.cs igual que el
# alumno, primero el punto 1 y después el punto 2. Git ignora ese archivo, así que el árbol
# queda limpio.
set -u
. "$(dirname "$0")/comun.sh"

INTENTOS=10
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

# Diferencias de saldo, "cuenta diferencia" de las cuentas que no cuadran.
diferencias() { comparar_saldos "$@" | awk '$4!="0.00" {print $1, $4}' | una_linea; }
# Lo que suman por cuenta los pagos cuyos Id llegan por la entrada. $1 es 1 o -1.
suma_de_ids() {
  while read -r id; do pagos_validos "$PAGOS" | awk -v i="$id" -v s="$1" '$1==i {print $2, s*$3}'; done | sumar | una_linea
}
procesados() { grep -c '^\[OK\] .* id=' "$1"; }
esperar_procesados() { n=0; until [ "$(procesados "$1")" -ge "$2" ] || [ "$n" -gt 900 ]; do n=$((n + 1)); sleep 0.1; done; }

# Vuelve al principio. Borra el libro y reposiciona el grupo, que debe estar detenido.
desde_cero() {
  esperar_valor miembros_activos "0" 90 || error "El grupo sigue con consumidores conectados"
  rm -f "$MI_SALDOS"
  kcg --reset-offsets --group "$GRUPO" --topic "$TOPIC" --to-earliest --execute >/dev/null 2>&1
  comparar_valor "$1. Confirmados y lag desde cero" "0 $n_pagos" "$(leidos_y_lag)"
}

# Confirmación manual. Mata el consumidor entre dos confirmaciones y lo reinicia hasta el final.
# Deja en c_muerte y a_muerte lo confirmado y lo aplicado al morir.
morir_y_reiniciar() {
  arrancar "$TMP/$1-a.txt"; c=$PID_APP
  esperar_procesados "$TMP/$1-a.txt" 7
  matar "$c"
  c_muerte="$(confirmados)"; a_muerte="$(cuantos_aplicados)"
  info "$1. Muere con ${a_muerte} aplicados y ${c_muerte} confirmados"
  t0=$(date +%s)
  arrancar "$TMP/$1-b.txt"; c=$PID_APP
  esperar_procesados "$TMP/$1-b.txt" 1
  info "$1. El reinicio procesa su primer pago a los $(( $(date +%s) - t0 )) s"
  esperar_valor leidos_y_lag "$n_pagos 0" 90 || true
  detener "$c"
  comparar_valor "$1. Confirmados y lag al terminar" "$n_pagos 0" "$(leidos_y_lag)"
}

inicio=$(date +%s)
bash "${ACT_DIR}/preparar.sh" || exit 1
n_pagos=$(pagos_validos "$PAGOS" | grep -c .)
n_mezcla=$(sin_cr < "$MEZCLA" | grep -c .)
total=$((n_pagos + n_mezcla))
echo

info "R1. Crear los topics, copiar la plantilla y publicar act05-pagos.txt"
crear_topic "$TOPIC" "$PARTICIONES"; crear_topic "$TOPIC_ERRORES" 1
cp "${ACT_DIR}/plantillas/consumidor.json" "$MI_CONSUMIDOR"
publicar "$PAGOS"
comparar_valor "R1. Eventos en ${TOPIC}" "$n_pagos" "$(eventos_en_topic "$TOPIC")"

info "R2. Sin los puntos, confirmación manual y kill -9 entre dos confirmaciones"
morir_y_reiniciar R2
comparar_valor "R2. Murió con pagos aplicados sin confirmar" "si" "$(si_no [ "$a_muerte" -gt "$c_muerte" ])"
comparar_valor "R2. Pagos aplicados dos veces" "$((a_muerte - c_muerte))" "$(ids_repetidos | grep -c .)"
comparar_valor "R2. Cada saldo difiere en lo que suman los repetidos" "$(ids_repetidos | suma_de_ids 1)" "$(diferencias "$PAGOS")"
comparar_valor "R2. Pagos sin aplicar" "0" "$(ids_faltantes "$PAGOS" | grep -c .)"

info "R3. Confirmación automática con auto.commit.interval.ms 1000, DemoraMs 8000 y kill -9 mientras procesa"
intento=0; perdio=no
while [ "$perdio" = "no" ] && [ "$intento" -lt "$INTENTOS" ]; do
  intento=$((intento + 1))
  desde_cero "R3, intento ${intento}"
  arrancar "$TMP/r3.txt" --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=8000; c=$PID_APP
  # Se mata apenas lo confirmado supera lo aplicado, es decir, durante el procesamiento.
  limite=$(( $(date +%s) + 60 ))
  while [ "$(date +%s)" -le "$limite" ]; do
    conf="$(confirmados)"
    [ "$conf" -gt "$(cuantos_aplicados)" ] && break
  done
  matar "$c"
  c_muerte="$(confirmados)"; a_muerte="$(cuantos_aplicados)"
  info "R3, intento ${intento}. Muere con ${a_muerte} aplicados y ${c_muerte} confirmados"
  [ "$c_muerte" -gt "$a_muerte" ] && perdio=si
done
comparar_valor "R3. Se perdió algún pago en ${intento} intento(s)" "si" "$perdio"
arrancar "$TMP/r3b.txt" --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=100; c=$PID_APP
esperar_valor leidos_y_lag "$n_pagos 0" 120 || true
# La confirmación automática llega antes de procesar el último. Se espera a que se aplique.
sleep 2; detener "$c"
comparar_valor "R3. Pagos sin aplicar" "$((c_muerte - a_muerte))" "$(ids_faltantes "$PAGOS" | grep -c .)"
comparar_valor "R3. Cada saldo difiere en lo que suman los faltantes" "$(ids_faltantes "$PAGOS" | suma_de_ids -1)" "$(diferencias "$PAGOS")"
comparar_valor "R3. Pagos aplicados dos veces" "0" "$(ids_repetidos | grep -c .)"

info "R4. Punto 1 resuelto, confirmación manual y kill -9 desde cero"
completar_punto 1
comparar_valor "R4. Punto 1 resuelto y punto 2 pendiente" "si no" "$(si_no punto_resuelto 1) $(si_no punto_resuelto 2)"
compilar || fallos=$((fallos + 1))
desde_cero R4
morir_y_reiniciar R4
comparar_valor "R4. Pagos reprocesados que se saltan" "$((a_muerte - c_muerte))" "$(grep -c '^\[INFO\] .* id=' "$TMP/R4-b.txt")"
comparar_valor "R4. Hubo reproceso" "si" "$(si_no [ "$a_muerte" -gt "$c_muerte" ])"
comparar_valor "R4. Saldos iguales a los esperados" "$(saldos_esperados "$PAGOS" | una_linea)" "$(saldos_reales | una_linea)"
comparar_valor "R4. Pagos repetidos y sin aplicar" "0 0" "$(ids_repetidos | grep -c .) $(ids_faltantes "$PAGOS" | grep -c .)"

info "R5. Publicar act05-mezcla.txt sin el punto 2"
publicar "$MEZCLA"
comparar_valor "R5. Eventos en ${TOPIC}" "$total" "$(eventos_en_topic "$TOPIC")"
arrancar "$TMP/r5.txt" --Aplicacion:DemoraMs=0; c=$PID_APP
n=0; while kill -0 "$c" 2>/dev/null && [ "$n" -lt 90 ]; do n=$((n + 1)); sleep 1; done
detener "$c"
comparar_valor "R5. El consumidor se detiene con código" "1" "$CODIGO"
comparar_valor "R5. Errores que informa" "1" "$(grep -c '^\[ERROR\] Evento' "$TMP/r5.txt")"
info "R5. $(grep '^\[ERROR\]' "$TMP/r5.txt" | sin_cr)"
comparar_valor "R5. Eventos en ${TOPIC_ERRORES}" "0" "$(eventos_en_topic "$TOPIC_ERRORES")"

info "R6. Punto 2 resuelto"
completar_punto 2
compilar || fallos=$((fallos + 1))
arrancar "$TMP/r6.txt"; c=$PID_APP
limite=$(( $(date +%s) + 60 ))
until [ "$(cuantos_aplicados)" = "$(pagos_validos "$PAGOS" "$MEZCLA" | grep -c .)" ] && [ "$(eventos_en_topic "$TOPIC_ERRORES")" = "$(valores_invalidos "$MEZCLA" | grep -c .)" ] || [ "$(date +%s)" -gt "$limite" ]; do sleep 1; done
sleep 1; detener "$c"
leer_errores > "$TMP/errores.txt"
comparar_valor "R6. Valores apartados" "$(valores_invalidos "$MEZCLA" | sort | una_linea)" "$(cut -f3- "$TMP/errores.txt" | sort | una_linea)"
comparar_valor "R6. Motivos" "motivo:cuenta en null;motivo:falta monto;motivo:no es JSON" "$(cut -f1 "$TMP/errores.txt" | sort | una_linea)"

info "R7. El grupo con lag 0 y los saldos finales"
esperar_valor miembros_activos "0" 60 || true
comparar_valor "R7. Confirmados y lag del grupo" "$total 0" "$(leidos_y_lag)"
comparar_valor "R7. Saldos iguales a los esperados" "$(saldos_esperados "$PAGOS" "$MEZCLA" | una_linea)" "$(saldos_reales | una_linea)"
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
