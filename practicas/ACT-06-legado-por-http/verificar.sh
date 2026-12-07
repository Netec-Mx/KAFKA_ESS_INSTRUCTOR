#!/usr/bin/env bash
# Comprueba el estado final de ACT-06 sin modificar nada.
# Los pagos del legado se comparan con datos/act06-legado.txt y los del productor .NET,
# que tienen Id y monto fijados por la semilla, con datos/act06-productor.txt.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
sin_cr < "$LEGADO" | grep . > "$TMP/legado.txt"
n_legado=$(grep -c . "$TMP/legado.txt")
n_net="$(esperados_net | grep -c .)"
total=$((n_net + n_legado))
desde_cero="Ejecute preparar.sh y empiece de nuevo."

# 1. Los dos archivos del alumno.
for nombre in productor consumidor; do
  if [ -f "${ACT_DIR}/mi-${nombre}.json" ]; then
    ok "mi-${nombre}.json existe"
  else
    pendiente "No existe mi-${nombre}.json" "Copie plantillas/${nombre}.json a mi-${nombre}.json en ${ACT_REL} (R1)."
  fi
done

# 2. Los topics.
for t in $TOPICS; do
  [ "$t" = "$TOPIC_PRUEBA" ] && paso=R2 || paso=R1
  if topic_existe "$t"; then
    p="$(particiones_de "$t")"
    if [ "$p" = "$PARTICIONES" ]; then
      ok "El topic ${t} tiene ${p} particiones"
    else
      pendiente "El topic ${t} tiene ${p} particiones y se esperaban ${PARTICIONES}" \
        "${desde_cero} Créelo con --partitions ${PARTICIONES} (${paso})."
    fi
  else
    pendiente "No existe el topic ${t}" "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (${paso})."
  fi
done

# 3. El pago de prueba en los dos formatos.
if topic_existe "$TOPIC_PRUEBA"; then
  leer_topic "$TOPIC_PRUEBA" > "$TMP/prueba.txt"
  p_text="$(particiones_de_clave "$TMP/prueba.txt" "$CUENTA_PRUEBA")"
  p_json="$(particiones_de_clave "$TMP/prueba.txt" "\"${CUENTA_PRUEBA}\"")"
  if [ -n "$p_text" ]; then
    ok "En formato text la clave es ${CUENTA_PRUEBA} y quedó en la partición ${p_text}"
  else
    pendiente "No hay un pago de prueba con clave ${CUENTA_PRUEBA} en ${TOPIC_PRUEBA}" \
      "Publíquelo con curl y Content-Type ${FORMATO_TEXT} (R2)."
  fi
  if [ -n "$p_json" ] && [ "$p_json" != "$p_text" ]; then
    ok "En formato json la clave es \"${CUENTA_PRUEBA}\", con comillas, y quedó en la partición ${p_json}"
  else
    pendiente "No hay un pago de prueba con clave \"${CUENTA_PRUEBA}\", con comillas, en otra partición de ${TOPIC_PRUEBA}" \
      "Repita el mismo curl con Content-Type ${FORMATO_JSON} (R3)."
  fi
fi

# 4. Los pagos de cada camino y sus particiones.
esperados > "$TMP/esperados.txt"
if topic_existe "$TOPIC"; then
  leer_topic "$TOPIC" > "$TMP/topic.txt"
  eventos=$(grep -c . "$TMP/topic.txt")
  legado_en_topic "$TMP/topic.txt" > "$TMP/l.txt"
  net_en_topic "$TMP/topic.txt" > "$TMP/n.txt"
  l=$(grep -c . "$TMP/l.txt"); lu=$(sort -u "$TMP/l.txt" | grep -c .); n=$(grep -c . "$TMP/n.txt")
  if [ "$(sort "$TMP/n.txt")" = "$(esperados_net | sort)" ]; then
    ok "El topic ${TOPIC} tiene los ${n} pagos del productor .NET, los de act06-productor.txt"
  else
    pendiente "El topic ${TOPIC} tiene ${n} pagos del productor .NET que no coinciden con los ${n_net} de act06-productor.txt" \
      "Publique una sola vez con --configuracion ${ACT_REL}/mi-productor.json y la Semilla de la plantilla (R1). Si ya publicó, ejecute preparar.sh y empiece de nuevo."
  fi
  if [ "$l" = "$n_legado" ] && [ "$lu" = "$n_legado" ]; then
    ok "El topic ${TOPIC} tiene los ${l} pagos de act06-legado.txt, tal como están en el archivo"
  else
    pendiente "El topic ${TOPIC} tiene ${lu} de los ${n_legado} pagos de act06-legado.txt, en ${l} eventos" \
      "Ejecute legado.sh una sola vez, con formato text (R4). Si ya publicó, ejecute preparar.sh y empiece de nuevo."
  fi
  if [ "$eventos" != "$((n + l))" ]; then
    pendiente "El topic ${TOPIC} tiene $((eventos - n - l)) eventos que no son un pago válido con su cuenta como clave" \
      "Se publicó con otro formato o con otra clave. ${desde_cero} Use ${FORMATO_TEXT} (R4)."
  fi
  particiones_por_camino "$TMP/topic.txt" > "$TMP/caminos.txt"
  for cuenta in $(esperados_legado | awk '{print $2}' | sort -u); do
    set -- $(grep "^${cuenta} " "$TMP/caminos.txt")
    pn="${2:-}"; pn="${pn#net=}"; pl="${3:-}"; pl="${pl#legado=}"
    case "$pn$pl" in *,*) varias=si ;; *) varias=no ;; esac
    if [ -n "$pn" ] && [ "$pn" = "$pl" ] && [ "$varias" = "no" ]; then
      ok "${cuenta} está solo en la partición ${pn}, por .NET y por HTTP"
    else
      pendiente "${cuenta} está en la(s) partición(es) ${pn:-ninguna} por .NET y ${pl:-ninguna} por HTTP" \
        "Los dos caminos deben usar la misma clave y el mismo particionador. Use partitioner murmur2_random (R1) y formato text (R4). ${desde_cero}"
    fi
  done
fi

# 5. El libro de saldos, cuenta por cuenta y pago por pago.
if [ -f "$MI_SALDOS" ]; then
  comparar_saldos "$TMP/esperados.txt" > "$TMP/saldos.txt"
  while read -r cuenta esperado real diferencia; do
    if [ "$diferencia" = "0.00" ]; then
      ok "${cuenta} tiene el saldo esperado, ${real}"
    else
      pendiente "${cuenta} tiene saldo ${real} y se esperaba ${esperado}, diferencia ${diferencia}" \
        "Detenga el consumidor, borre mi-saldos.json, reposicione el grupo al inicio y lea de nuevo (R6)."
    fi
  done < "$TMP/saldos.txt"
  if [ "$(ids_aplicados | sort)" = "$(awk '{print $1}' "$TMP/esperados.txt" | sort)" ] && [ "$(cuantos_aplicados)" = "$total" ]; then
    ok "Los ${total} pagos están aplicados una sola vez"
  else
    pendiente "El libro tiene $(cuantos_aplicados) aplicaciones de $(ids_aplicados | sort -u | grep -c .) pagos distintos y se esperaban los ${total}, una vez cada uno" \
      "Lea todo el topic con el consumidor de ACT-05 completo (R6)."
  fi
else
  pendiente "No existe mi-saldos.json" "Arranque el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json (R6)."
fi
if topic_existe "$TOPIC_ERRORES"; then
  e="$(eventos_en_topic "$TOPIC_ERRORES")"
  if [ "$e" = "0" ]; then
    ok "${TOPIC_ERRORES} está vacío, ningún pago se rechazó"
  else
    pendiente "${TOPIC_ERRORES} tiene ${e} eventos y se esperaban 0" \
      "Mire el motivo con kafka-console-consumer.sh y print.headers=true. ${desde_cero}"
  fi
fi

# 6. El grupo al día.
if grupo_existe "$GRUPO"; then
  m="$(miembros_activos)"
  if [ "$m" = "0" ]; then
    ok "El grupo ${GRUPO} no tiene consumidores conectados"
  else
    pendiente "El grupo ${GRUPO} tiene ${m} consumidor(es) conectado(s)" \
      "Deténgalos con Ctrl+C (R6). Uno que se cerró de golpe tarda unos 10 s en salir."
  fi
  set -- $(leidos_y_lag)
  if [ "$1" = "$total" ] && [ "$2" = "0" ]; then
    ok "El grupo ${GRUPO} confirmó los ${total} pagos (lag 0)"
  else
    pendiente "El grupo ${GRUPO} confirmó ${1} de ${total} pagos (lag ${2})" \
      "Arranque el consumidor, espere a que termine y deténgalo con Ctrl+C (R6)."
  fi
else
  pendiente "No existe el grupo ${GRUPO}" "Arranque el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json (R6)."
fi

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-06 completa"
  exit 0
fi
error "ACT-06 tiene ${fallos} punto(s) pendiente(s)"
exit 1
