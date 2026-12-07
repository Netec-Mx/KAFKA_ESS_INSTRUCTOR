#!/usr/bin/env bash
# Compara mi-saldos.json con lo esperado según los archivos de datos. No modifica nada.
# Uso, desde la raíz del repo
#   bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
#   bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt datos/act05-mezcla.txt
set -u
. "$(dirname "$0")/comun.sh"

[ $# -gt 0 ] || set -- "$PAGOS"
for f in "$@"; do [ -f "$f" ] || fallar "No existe el archivo ${f}."; done
[ -f "$MI_SALDOS" ] || fallar "No existe ${ACT_REL}/mi-saldos.json. Arranque el consumidor."

printf '%-10s %14s %14s %14s\n' cuenta esperado real diferencia
comparar_saldos "$@" | awk '{printf "%-10s %14s %14s %14s\n", $1, $2, $3, $4}'
detalle() { pagos_validos "$@" | while read -r id cuenta monto; do grep -q "$id" <<LISTA && echo "  ${id} ${cuenta} ${monto}"
$ids
LISTA
done; }
ids="$(ids_repetidos)"
echo "Pagos aplicados más de una vez, $(echo "$ids" | grep -c .)"
[ -n "$ids" ] && detalle "$@"
ids="$(ids_faltantes "$@")"
echo "Pagos sin aplicar, $(echo "$ids" | grep -c .)"
[ -n "$ids" ] && detalle "$@"
exit 0
