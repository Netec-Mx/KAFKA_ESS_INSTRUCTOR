#!/usr/bin/env bash
# Comprueba el estado final de ACT-02 sin modificar nada.
# Lee los topics partición por partición y sin grupo, así que no deja offsets.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno
n_clave=$(sin_cr < "$CON_CLAVE" | grep -c .)
n_durante=$(sin_cr < "$CON_CLAVE_DURANTE" | grep -c .)
n_tarde=$(sin_cr < "$CON_CLAVE_TARDE" | grep -c .)
n_sin=$(sin_cr < "$SIN_CLAVE" | grep -c .)
esperados=$((n_clave + n_durante + n_tarde))
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# 1. pagos-act02 con sus particiones y sus pagos.
if topic_existe "$TOPIC"; then
  p="$(particiones_de "$TOPIC")"
  if [ "$p" = "$PARTICIONES" ]; then
    ok "El topic ${TOPIC} tiene ${p} particiones"
  else
    pendiente "El topic ${TOPIC} tiene ${p} particiones y se esperaban ${PARTICIONES}" \
      "Ejecute preparar.sh y créelo de nuevo con --partitions ${PARTICIONES} (R1)."
  fi
  n="$(eventos_en_topic "$TOPIC")"
  if [ "$n" = "$esperados" ]; then
    ok "El topic ${TOPIC} tiene los ${n_clave} pagos de act02-con-clave.txt, los ${n_durante} de act02-durante-r5.txt y los ${n_tarde} de act02-con-clave-tarde.txt"
  elif [ "$n" -lt "$n_clave" ]; then
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${esperados}" \
      "Publique datos/act02-con-clave.txt con --reader-property parse.key=true y --reader-property key.separator=${SEPARADOR} (R1)."
  elif [ "$n" -lt $((n_clave + n_durante)) ]; then
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${esperados}" \
      "Falta publicar datos/act02-durante-r5.txt, con clave y con los cuatro consumidores conectados (R5b)."
  elif [ "$n" = $((n_clave + n_tarde)) ]; then
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${esperados}" \
      "Falta publicar datos/act02-durante-r5.txt (R5b). Ejecute preparar.sh y empiece de nuevo, para que queden en orden."
  elif [ "$n" -lt "$esperados" ]; then
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${esperados}" \
      "Falta publicar datos/act02-con-clave-tarde.txt, con clave y con los consumidores detenidos (R6)."
  else
    pendiente "El topic ${TOPIC} tiene ${n} pagos y se esperaban ${esperados}" \
      "Se publicó algún archivo más de una vez. Ejecute preparar.sh y empiece de nuevo."
  fi

  # 2. Cada cuenta en una sola partición, con su clave y en orden de secuencia.
  leer_topic "$TOPIC" | resumen_por_cuenta > "$TMP/obtenido.txt"
  resumen_esperado "$CON_CLAVE" "$CON_CLAVE_DURANTE" "$CON_CLAVE_TARDE" > "$TMP/esperado.txt"
  while read -r cuenta np secuencias claves; do
    linea="$(awk -v c="$cuenta" '$1==c' "$TMP/obtenido.txt")"
    if [ -z "$linea" ]; then
      pendiente "No hay pagos de ${cuenta} en ${TOPIC}" "Publique datos/act02-con-clave.txt (R1)."
      continue
    fi
    set -- $linea
    if [ "$4" != "ok" ]; then
      pendiente "Los pagos de ${cuenta} no llevan la cuenta como clave" \
        "Se publicaron sin clave. Ejecute preparar.sh y publique con --reader-property parse.key=true y --reader-property key.separator=${SEPARADOR} (R1)."
    elif [ "$2" != "1" ]; then
      pendiente "Los pagos de ${cuenta} están repartidos en $2 particiones" \
        "Con la misma clave todos los pagos van a la misma partición. Ejecute preparar.sh y publique con clave (R1)."
    elif [ "$3" != "$secuencias" ]; then
      pendiente "Los pagos de ${cuenta} tienen la secuencia $3 y se esperaba ${secuencias}" \
        "Publique cada archivo una sola vez y en el orden del recorrido (R1, R5b y R6)."
    else
      ok "${cuenta} tiene sus $(echo "$3" | tr ',' '\n' | grep -c .) pagos en una sola partición y en orden (${3})"
    fi
  done < "$TMP/esperado.txt"
else
  pendiente "No existe el topic ${TOPIC}" \
    "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (R1)."
fi

# 3. pagos-act02-sin-clave con todo el archivo repartido en más de una partición.
if topic_existe "$TOPIC_SC"; then
  n="$(eventos_en_topic "$TOPIC_SC")"
  con="$(particiones_con_eventos "$TOPIC_SC")"
  if [ "$n" != "$n_sin" ]; then
    pendiente "El topic ${TOPIC_SC} tiene ${n} pagos y se esperaban ${n_sin}" \
      "Publique datos/act02-sin-clave.txt una sola vez, desde el archivo y sin clave (R3)."
  elif [ "$con" -le 1 ]; then
    pendiente "Los ${n} pagos de ${TOPIC_SC} cayeron en una sola partición" \
      "Es azar, no un error. Sin clave el productor elige la partición de cada lote al azar, y con este archivo todo cae en una sola unas 4 de cada 1000 veces. Borre el topic con kafka-topics.sh --delete --topic ${TOPIC_SC}, créelo con ${PARTICIONES} particiones y publique el archivo otra vez (R3)."
  else
    ok "El topic ${TOPIC_SC} tiene los ${n} pagos repartidos en ${con} particiones ($(fin_por_particion "$TOPIC_SC" | awk '{printf "%sp%s=%s", (NR>1?" ":""), $1, $2}'))"
  fi
else
  pendiente "No existe el topic ${TOPIC_SC}" \
    "Créelo con ${PARTICIONES} particiones y publique datos/act02-sin-clave.txt (R3)."
fi

# 4. El grupo liquidacion terminó de reprocesar todo con lag 0.
pista_grupo="Detenga los consumidores, revise con --reset-offsets --to-earliest --dry-run, reposicione con --execute (R8) y lea de nuevo con --group ${GRUPO} (R9)."
if grupo_existe "$GRUPO"; then
  set -- $(leidos_y_lag)
  if [ "$1" = "$esperados" ] && [ "$2" = "0" ]; then
    ok "El grupo ${GRUPO} confirmó los ${esperados} pagos (lag 0)"
  else
    pendiente "El grupo ${GRUPO} confirmó ${1} de ${esperados} pagos (lag ${2})" "$pista_grupo"
  fi
else
  pendiente "No existe el grupo ${GRUPO}" "Lea ${TOPIC} con --group ${GRUPO} (R4)."
fi

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-02 completa"
  exit 0
fi
error "ACT-02 tiene ${fallos} punto(s) pendiente(s)"
exit 1
