#!/usr/bin/env bash
# Borra solo el clúster kind "pagos" del curso. Pide confirmación salvo con --si.
set -u

CLUSTER="pagos"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }

case "${1:-}" in
  "")   confirmar="si" ;;
  --si) confirmar="no" ;;
  *)    error "Opción desconocida ${1}. Uso bash bin/bajar.sh [--si]" ;;
esac

command -v kind >/dev/null 2>&1 || error "No se encontró kind."

if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  ok "El clúster ${CLUSTER} no existe, no hay nada que borrar"
  exit 0
fi

info "Se borrará el clúster kind ${CLUSTER}. Se pierden sus topics, eventos y offsets."
if [ "$confirmar" = "si" ]; then
  printf "Escriba si para continuar: "
  read -r respuesta
  [ "$respuesta" = "si" ] || { info "Cancelado, no se borró nada"; exit 0; }
fi

kind delete cluster --name "$CLUSTER" || error "kind no pudo borrar el clúster ${CLUSTER}."
ok "Clúster ${CLUSTER} borrado"
