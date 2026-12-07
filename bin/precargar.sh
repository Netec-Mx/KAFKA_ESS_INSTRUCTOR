#!/usr/bin/env bash
# Deja en esta máquina todo lo que levantar.sh, herramientas.sh y compilar.sh descargan. Las
# imágenes en Docker, la CLI de Kafka en tools/ y los paquetes NuGet en el caché local.
# Se ejecuta una vez con red. Se puede repetir, lo que ya está no se descarga de nuevo.
#   bash bin/precargar.sh
set -u

RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
INFRA="${RAIZ}/infra"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }

. "${RAIZ}/bin/lib-imagenes.sh"

# Muestra el error de Docker y dice si es de credenciales o de red. Las credenciales van
# primero porque Docker las pide antes de conectarse. Lo que no se reconoce no se atribuye.
falla_descarga() {
  causa="$(tr -d '\r' < "$TMP" | grep .)"
  echo "[INFO] Mensaje de Docker. ${causa:-ninguno}" >&2
  case "$causa" in
    *"getting credentials"*|*docker-credential-*|*unauthorized*|*"authentication required"*)
      error "No se pudo descargar $1. Es una falla de credenciales de Docker, no de red. Abra Docker Desktop, revise su sesión y repita desde una terminal del escritorio." ;;
    *"no such host"*|*"dial tcp"*|*"i/o timeout"*|*"TLS handshake timeout"*|*"network is unreachable"*|*"connection refused"*|*"connection reset"*|*"deadline exceeded"*|*Client.Timeout*)
      error "No se pudo descargar $1. Es una falla de red. Revise la conexión y repita." ;;
    *)
      error "No se pudo descargar $1. La causa está en el mensaje de Docker." ;;
  esac
}
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

command -v docker >/dev/null 2>&1 || error "No se encontró docker."
command -v dotnet >/dev/null 2>&1 || error "No se encontró dotnet. Instale el SDK de .NET 10, abra una terminal nueva y repita."
docker info >/dev/null 2>&1 || error "Docker no responde. Inicie Docker Desktop y repita."

# 1. Imágenes
imagenes="$(imagen_nodo; imagenes_strimzi)"
[ "$(echo "$imagenes" | grep -c .)" = "4" ] || error "No se pudieron leer las 4 imágenes de los manifiestos de infra/."
for img in $imagenes; do
  if docker image inspect "$img" >/dev/null 2>&1; then
    ok "Ya está en Docker ${img}"
  else
    info "Descargando ${img}"
    docker pull "$img" 2> "$TMP" || falla_descarga "$img"
    ok "Descargada ${img}"
  fi
done

# 2. CLI de Kafka
bash "${RAIZ}/bin/herramientas.sh" || error "No se pudo preparar la CLI de Kafka. Revise la conexión y repita."

# 3. Paquetes NuGet
cd "$RAIZ" || error "No se pudo entrar a la raíz del repo."
salida="$(dotnet restore src/Pagos.slnx --disable-build-servers 2>&1)" || {
  echo "$salida"
  error "No se pudieron descargar los paquetes NuGet. Revise la conexión y repita."
}
ok "Paquetes NuGet del curso en el caché local"

ok "Máquina precargada"
