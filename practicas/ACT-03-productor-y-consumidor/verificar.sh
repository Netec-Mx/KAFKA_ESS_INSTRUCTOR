#!/usr/bin/env bash
# Comprueba el estado final de ACT-03 sin modificar nada.
# Lee el topic partición por partición y sin grupo, así que no deja offsets.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno

# 1. Los dos archivos del alumno, sin valores pendientes.
for par in "productor:${MI_PRODUCTOR}" "consumidor:${MI_CONSUMIDOR}"; do
  nombre="${par%%:*}"; archivo="${par#*:}"
  if [ ! -f "$archivo" ]; then
    pendiente "No existe mi-${nombre}.json" "Copie plantillas/${nombre}.json a mi-${nombre}.json en ${ACT_REL} (R1)."
    continue
  fi
  faltan="$(sin_cr < "$archivo" | sed -n 's/.*"\([^"]*\)"[[:space:]]*:[[:space:]]*"COMPLETAR".*/\1/p' | tr '\n' ' ' | sed 's/ $//')"
  if grep -q '"COMPLETAR"' "$archivo"; then
    pendiente "mi-${nombre}.json tiene valores COMPLETAR. ${faltan:-revise el archivo}" "Complete cada valor y guarde el archivo (R3 y R5)."
  else
    ok "mi-${nombre}.json existe y no tiene valores COMPLETAR"
  fi
done

# 2. El productor usa el particionador de Java y deja acks en su valor por defecto.
if [ -f "$MI_PRODUCTOR" ]; then
  v="$(valor_json "$MI_PRODUCTOR" partitioner)"
  if [ "$v" = "murmur2_random" ]; then
    ok "mi-productor.json tiene partitioner murmur2_random"
  else
    pendiente "mi-productor.json tiene partitioner \"${v}\" y se esperaba murmur2_random" \
      "Con ese valor .NET elige las mismas particiones que la CLI (R5)."
  fi
  if grep -Eq '"(Kafka:)?(acks|request\.required\.acks)"' "$MI_PRODUCTOR"; then
    pendiente "mi-productor.json fija acks" "Quite acks del archivo. En R8 se agrega solo por línea de comandos."
  else
    ok "mi-productor.json no fija acks"
  fi
fi

# 3. Los pagos del topic y la partición de cada cuenta.
if topic_existe "$TOPIC"; then
  p="$(particiones_de "$TOPIC")"
  if [ "$p" = "$PARTICIONES" ]; then
    ok "El topic ${TOPIC} tiene ${p} particiones"
  else
    pendiente "El topic ${TOPIC} tiene ${p} particiones y se esperaban ${PARTICIONES}" \
      "Bórrelo y créelo de nuevo con --partitions ${PARTICIONES} (R5)."
  fi
  n="$(eventos_en_topic "$TOPIC")"
  if [ "$n" = "$ESPERADOS" ]; then
    ok "El topic ${TOPIC} tiene ${n} pagos"
  elif [ "$n" -lt "$ESPERADOS" ]; then
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${ESPERADOS}" \
      "Ejecute el productor con --configuracion ${ACT_REL}/mi-productor.json (R5)."
  else
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${ESPERADOS}" \
      "Bórrelo, créelo de nuevo y publique una sola vez (R5). Los pagos de R8 van a ${TOPIC_ACKS}."
  fi
  reparto=" $(reparto_de_claves "$TOPIC") "
  for m in $MAPA_CLI; do
    cuenta="${m%%:*}"; resto="${m#*:}"; part="${resto%%:*}"; cant="${resto#*:}"
    hay="$(echo "$reparto" | tr ' ' '\n' | grep "^${cuenta}:" | tr '\n' ' ' | sed 's/ $//')"
    if [ "$hay" = "$m" ]; then
      ok "${cuenta} tiene sus ${cant} pagos en la partición ${part}, la misma que le asigna la CLI"
    elif [ -z "$hay" ]; then
      pendiente "No hay pagos de ${cuenta} en ${TOPIC}" "Publique con el productor .NET (R5)."
    else
      pendiente "${cuenta} tiene $(echo "$hay" | tr ' ' '\n' | awk -F: '{printf "%s%s pagos en la partición %s", (NR>1 ? " y " : ""), $3, $2}') y se esperaban ${cant} en la partición ${part}" \
        "Borre y cree de nuevo ${TOPIC}, complete partitioner con murmur2_random y publique una sola vez (R5)."
    fi
  done
else
  pendiente "No existe el topic ${TOPIC}" \
    "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (R1)."
fi

# 4. El consumidor .NET procesó todo.
if grupo_existe "$GRUPO"; then
  set -- $(leidos_y_lag)
  if [ "$1" = "$ESPERADOS" ] && [ "$2" = "0" ]; then
    ok "El grupo ${GRUPO} confirmó los ${ESPERADOS} pagos (lag 0)"
  else
    pendiente "El grupo ${GRUPO} confirmó ${1} de ${ESPERADOS} pagos (lag ${2})" \
      "Ejecute el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json, espere a que procese los ${ESPERADOS} y deténgalo con Ctrl+C (R6)."
  fi
else
  pendiente "No existe el grupo ${GRUPO}" \
    "Ponga ${GRUPO} en group.id de mi-consumidor.json y ejecute el consumidor (R3 y R6)."
fi

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-03 completa"
  exit 0
fi
error "ACT-03 tiene ${fallos} punto(s) pendiente(s)"
exit 1
