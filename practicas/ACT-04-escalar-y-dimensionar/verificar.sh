#!/usr/bin/env bash
# Comprueba el estado final de ACT-04 sin modificar nada. Tarda unos segundos, porque
# mira dos veces el topic para saber si el productor sigue corriendo.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno

# 1. Los dos archivos del alumno.
for nombre in productor consumidor; do
  if [ -f "${ACT_DIR}/mi-${nombre}.json" ]; then
    ok "mi-${nombre}.json existe"
  else
    pendiente "No existe mi-${nombre}.json" "Copie plantillas/${nombre}.json a mi-${nombre}.json en ${ACT_REL} (R1)."
  fi
done

# 2. El topic, con pagos en todas sus particiones y sin productor corriendo.
eventos=0
if topic_existe "$TOPIC"; then
  p="$(particiones_de "$TOPIC")"
  if [ "$p" = "$PARTICIONES" ]; then
    ok "El topic ${TOPIC} tiene ${p} particiones"
  else
    pendiente "El topic ${TOPIC} tiene ${p} particiones y se esperaban ${PARTICIONES}" \
      "Ejecute preparar.sh y créelo de nuevo con --partitions ${PARTICIONES} (R1)."
  fi
  if topic_crece; then
    pendiente "El topic ${TOPIC} sigue recibiendo pagos" "Detenga el productor con Ctrl+C (R10)."
  else
    ok "El productor está detenido"
  fi
  eventos="$(eventos_en_topic)"
  con="$(particiones_con_eventos)"
  if [ "$con" = "$PARTICIONES" ]; then
    ok "El topic ${TOPIC} tiene ${eventos} pagos en ${con} particiones ($(fin_por_particion | awk '{printf "%sp%s=%s", (NR>1?" ":""), $1, $2}'))"
  else
    pendiente "El topic ${TOPIC} tiene pagos en ${con} particiones y se esperaban ${PARTICIONES}" \
      "Arranque el productor con --configuracion ${ACT_REL}/mi-productor.json, sin cambiar las cuentas (R2)."
  fi
else
  pendiente "No existe el topic ${TOPIC}" \
    "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (R1)."
fi

# 3. El grupo liquidacion-act04 detenido y al día.
if grupo_existe "$GRUPO"; then
  m="$(miembros_activos "$GRUPO")"
  if [ "$m" = "0" ]; then
    ok "El grupo ${GRUPO} no tiene consumidores conectados"
  else
    pendiente "El grupo ${GRUPO} tiene ${m} consumidor(es) conectado(s)" \
      "Deténgalos con Ctrl+C (R10). Uno que se cerró de golpe tarda unos 10 s en salir."
  fi
  set -- $(leidos_y_lag "$GRUPO")
  if [ "$eventos" -gt 0 ] && [ "$1" = "$eventos" ] && [ "$2" = "0" ]; then
    ok "El grupo ${GRUPO} confirmó los ${eventos} pagos (lag 0)"
  else
    pendiente "El grupo ${GRUPO} confirmó ${1} de ${eventos} pagos (lag ${2})" \
      "Con el productor detenido, arranque un consumidor sin DemoraMs, espere a que llegue a lag 0 y deténgalo con Ctrl+C (R10)."
  fi
else
  pendiente "No existe el grupo ${GRUPO}" \
    "Arranque el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json (R3)."
fi

# 4. La comparación de auto.offset.reset. Los dos grupos en Kafka y lo que leyó cada uno.
for modo in earliest latest; do
  if [ "$modo" = "earliest" ]; then g="$GRUPO_EARLIEST"; f="$MI_EARLIEST"; else g="$GRUPO_LATEST"; f="$MI_LATEST"; fi
  pista="Con el productor corriendo, arranque un consumidor con --Kafka:group.id=${g} y --Kafka:auto.offset.reset=${modo}, guarde su salida con tee -i en ${ACT_REL}/$(basename "$f") y déjelo unos 15 s (R8)."
  if grupo_existe "$g"; then
    ok "El grupo ${g} existe"
  else
    pendiente "No existe el grupo ${g}" "$pista"
  fi
  if [ ! -f "$f" ]; then
    pendiente "No existe $(basename "$f")" "$pista"
    continue
  fi
  primeros="$(primeros_offsets "$f")"
  if [ -z "$primeros" ]; then
    pendiente "$(basename "$f") no tiene ningún pago" "$pista"
  elif [ "$modo" = "earliest" ]; then
    if [ "$primeros" = "0:0 1:0 2:0" ]; then
      ok "Con earliest el primer offset de cada partición fue 0 (${primeros})"
    else
      pendiente "mi-earliest.txt empieza en ${primeros} y se esperaba 0:0 1:0 2:0" \
        "El grupo ya tenía offsets o usó otro valor. Repita la práctica desde preparar.sh. ${pista}"
    fi
  elif echo "$primeros" | tr ' ' '\n' | grep -q ':0$'; then
    pendiente "mi-latest.txt empieza en ${primeros} y con latest no debe leer desde el offset 0" \
      "El grupo no era nuevo o usó earliest. Repita la práctica desde preparar.sh. ${pista}"
  else
    ok "Con latest el primer offset fue posterior al inicio (${primeros})"
  fi
done

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-04 completa"
  exit 0
fi
error "ACT-04 tiene ${fallos} punto(s) pendiente(s)"
exit 1
