#!/usr/bin/env bash
# Compila las aplicaciones .NET en Release y las deja listas para ejecutar en apps/.
# Uso
#   bash bin/compilar.sh                      todas
#   bash bin/compilar.sh productor consumidor solo las indicadas
# Aplicaciones productor, consumidor y consumidor-saldos. Se puede repetir.
# Funciona sin red si los paquetes ya están en el caché local, ver bin/precargar.sh.
# Al terminar apaga los servidores de compilación del SDK, que si no quedan en memoria.
set -u

RAIZ="$(cd "$(dirname "$0")/.." && pwd)"

ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }

command -v dotnet >/dev/null 2>&1 || error "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
cd "$RAIZ" || error "No se pudo entrar a la raíz del repo."

# También si la compilación falla. El código de salida no cambia.
trap 'dotnet build-server shutdown >/dev/null 2>&1' EXIT

[ $# -gt 0 ] || set -- productor consumidor consumidor-saldos
for app in "$@"; do
  case "$app" in
    productor)         proyecto="src/Pagos.Productor" ;;
    consumidor)        proyecto="src/Pagos.Consumidor" ;;
    consumidor-saldos) proyecto="practicas/ACT-05-fallas-sin-perder-pagos/ConsumidorSaldos" ;;
    *) error "No se conoce la aplicación ${app}. Use productor, consumidor o consumidor-saldos." ;;
  esac
  # La salida de dotnet se muestra solo si falla. Las rutas son relativas, por Git Bash.
  salida="$(dotnet publish "$proyecto" -c Release -o "apps/${app}" 2>&1)" || {
    echo "$salida"
    error "No se pudo compilar ${app}. Revise los errores de arriba y, si la aplicación está corriendo, deténgala y repita."
  }
  ok "${app} compilado en apps/${app}"
done
