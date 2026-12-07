#!/usr/bin/env bash
# Comprueba el estado final de ACT-05 sin modificar nada.
# Los valores esperados salen de los archivos de datos.
set -u
. "$(dirname "$0")/comun.sh"

fallos=0
pendiente() { error "$1"; echo "        Pista. $2"; fallos=$((fallos + 1)); }

comprobar_entorno
[ -f "$PROCESADOR" ] || fallar "Falta ${PROCESADOR#"$RAIZ"/}. Ejecute bash ${ACT_REL}/preparar.sh desde la raíz del repo."
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
n_pagos=$(pagos_validos "$PAGOS" | grep -c .)
n_mezcla=$(sin_cr < "$MEZCLA" | grep -c .)
n_validos=$(pagos_validos "$PAGOS" "$MEZCLA" | grep -c .)
valores_invalidos "$PAGOS" "$MEZCLA" | sort > "$TMP/invalidos.txt"
n_invalidos=$(grep -c . "$TMP/invalidos.txt")
total=$((n_pagos + n_mezcla))

# 1. Los dos puntos del código.
for p in 1 2; do
  if punto_resuelto "$p"; then
    ok "El punto ${p} de Procesador.cs está resuelto"
  else
    [ "$p" = "1" ] && paso="R4, salte el pago si su Id ya está aplicado" || paso="R6, publique el evento inválido en ${TOPIC_ERRORES}"
    pendiente "El punto ${p} de Procesador.cs tiene la marca COMPLETAR ACT-05" \
      "${paso}. Al terminar borre la marca y compile con bash bin/compilar.sh consumidor-saldos."
  fi
done

# 2. Los eventos publicados.
if topic_existe "$TOPIC"; then
  n="$(eventos_en_topic "$TOPIC")"
  if [ "$n" = "$total" ]; then
    ok "El topic ${TOPIC} tiene los ${n_pagos} eventos de act05-pagos.txt y los ${n_mezcla} de act05-mezcla.txt"
  elif [ "$n" -lt "$total" ]; then
    pendiente "El topic ${TOPIC} tiene ${n} eventos y se esperaban ${total}" \
      "Publique con clave datos/act05-pagos.txt (R1) y datos/act05-mezcla.txt (R5)."
  else
    pendiente "El topic ${TOPIC} tiene ${n} eventos y se esperaban ${total}" \
      "Se publicó algún archivo más de una vez. Ejecute preparar.sh y empiece de nuevo."
  fi
else
  pendiente "No existe el topic ${TOPIC}" "Créelo con kafka-topics.sh --create y ${PARTICIONES} particiones (R1)."
fi

# 3. El libro de saldos, cuenta por cuenta y pago por pago.
if [ -f "$MI_SALDOS" ]; then
  comparar_saldos "$PAGOS" "$MEZCLA" > "$TMP/saldos.txt"
  while read -r cuenta esperado real diferencia; do
    if [ "$diferencia" = "0.00" ]; then
      ok "${cuenta} tiene el saldo esperado, ${real}"
    else
      pendiente "${cuenta} tiene saldo ${real} y se esperaba ${esperado}, diferencia ${diferencia}" \
        "Borre mi-saldos.json, borre y cree de nuevo ${TOPIC_ERRORES}, reposicione el grupo al inicio y lea de nuevo con el punto 1 resuelto y enable.auto.commit en false (R4 y R6)."
    fi
  done < "$TMP/saldos.txt"
  rep=$(ids_repetidos | grep -c .); fal=$(ids_faltantes "$PAGOS" "$MEZCLA" | grep -c .); apl=$(cuantos_aplicados)
  if [ "$rep" = "0" ] && [ "$fal" = "0" ] && [ "$apl" = "$n_validos" ]; then
    ok "Los ${n_validos} pagos válidos están aplicados una sola vez"
  else
    pendiente "El libro tiene ${apl} aplicaciones, con ${rep} pagos repetidos y ${fal} sin aplicar, y se esperaban ${n_validos}" \
      "Repetidos, resuelva el punto 1 (R4). Sin aplicar, lea con enable.auto.commit en false (R3 y R4) y publique act05-mezcla.txt (R5)."
  fi
else
  pendiente "No existe mi-saldos.json" "Arranque el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json (R2)."
fi

# 4. Los inválidos apartados con su motivo.
if topic_existe "$TOPIC_ERRORES"; then
  leer_errores > "$TMP/errores.txt"
  cut -f3- "$TMP/errores.txt" | sort > "$TMP/valores.txt"
  con_motivo=$(cut -f1 "$TMP/errores.txt" | grep -c '^motivo:..*')
  if [ "$(cat "$TMP/valores.txt")" != "$(cat "$TMP/invalidos.txt")" ]; then
    pendiente "${TOPIC_ERRORES} tiene $(grep -c . "$TMP/valores.txt") eventos que no coinciden con los ${n_invalidos} inválidos de los datos" \
      "Resuelva el punto 2, publicando el valor original una sola vez (R6)."
  elif [ "$con_motivo" != "$n_invalidos" ]; then
    pendiente "${con_motivo} de los ${n_invalidos} eventos de ${TOPIC_ERRORES} tienen el encabezado motivo" \
      "Agregue el encabezado motivo al publicar en el punto 2 (R6)."
  else
    ok "${TOPIC_ERRORES} tiene los ${n_invalidos} eventos inválidos con su motivo ($(cut -f1 "$TMP/errores.txt" | sed 's/^motivo://' | una_linea))"
  fi
else
  pendiente "No existe el topic ${TOPIC_ERRORES}" "Créelo con kafka-topics.sh --create y 1 partición (R1)."
fi

# 5. El grupo al día.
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
    ok "El grupo ${GRUPO} confirmó los ${total} eventos (lag 0)"
  else
    pendiente "El grupo ${GRUPO} confirmó ${1} de ${total} eventos (lag ${2})" \
      "Con los dos puntos resueltos, arranque el consumidor, espere a que termine y deténgalo con Ctrl+C, que confirma lo pendiente (R6)."
  fi
else
  pendiente "No existe el grupo ${GRUPO}" "Arranque el consumidor con --configuracion ${ACT_REL}/mi-consumidor.json (R2)."
fi

echo
if [ "$fallos" -eq 0 ]; then
  ok "ACT-05 completa"
  exit 0
fi
error "ACT-05 tiene ${fallos} punto(s) pendiente(s)"
exit 1
