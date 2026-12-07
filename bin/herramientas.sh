#!/usr/bin/env bash
# Descarga la CLI de Apache Kafka 4.2.1, verifica su SHA-512 contra el archivo
# oficial de Apache y la deja descomprimida en tools/. Se puede repetir sin daño.
set -u

KAFKA_VERSION="4.2.1"
SCALA_VERSION="2.13"
NOMBRE="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
ARCHIVO="${NOMBRE}.tgz"
ESPEJOS="https://downloads.apache.org/kafka https://archive.apache.org/dist/kafka"

RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
TOOLS="${RAIZ}/tools"
DESTINO="${TOOLS}/${NOMBRE}"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }

calcular_sha512() {
  if command -v sha512sum >/dev/null 2>&1; then
    sha512sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 512 "$1" | awk '{print $1}'
  else
    error "No se encontró sha512sum ni shasum para verificar la descarga."
  fi
}

# El archivo .sha512 de Apache viene en mayúsculas, en grupos y en varias líneas.
normalizar_sha512() {
  sed "s/^${ARCHIVO}://" "$1" | tr -d ' \t\r\n' | tr 'ABCDEF' 'abcdef'
}

if [ -x "${DESTINO}/bin/kafka-topics.sh" ]; then
  ok "La CLI de Kafka ${KAFKA_VERSION} ya está en tools/${NOMBRE}"
  exit 0
fi

command -v curl >/dev/null 2>&1 || error "No se encontró curl."
command -v tar  >/dev/null 2>&1 || error "No se encontró tar."
mkdir -p "$TOOLS" || error "No se pudo crear la carpeta tools/."

descargado=""
for base in $ESPEJOS; do
  info "Descargando ${ARCHIVO}.sha512 desde ${base}"
  if curl -fsSL -o "${TOOLS}/${ARCHIVO}.sha512" "${base}/${KAFKA_VERSION}/${ARCHIVO}.sha512"; then
    if [ ! -f "${TOOLS}/${ARCHIVO}" ]; then
      info "Descargando ${ARCHIVO} desde ${base}"
      if ! curl -fSL --progress-bar -o "${TOOLS}/${ARCHIVO}.parcial" "${base}/${KAFKA_VERSION}/${ARCHIVO}"; then
        rm -f "${TOOLS}/${ARCHIVO}.parcial"
        continue
      fi
      mv "${TOOLS}/${ARCHIVO}.parcial" "${TOOLS}/${ARCHIVO}"
    fi
    descargado="si"
    break
  fi
done
[ -n "$descargado" ] || error "No se pudo descargar ${ARCHIVO} desde Apache."

esperado="$(normalizar_sha512 "${TOOLS}/${ARCHIVO}.sha512")"
obtenido="$(calcular_sha512 "${TOOLS}/${ARCHIVO}")"
info "SHA-512 esperado  ${esperado}"
info "SHA-512 obtenido  ${obtenido}"
if [ -z "$esperado" ] || [ "$esperado" != "$obtenido" ]; then
  rm -f "${TOOLS}/${ARCHIVO}"
  error "El SHA-512 no coincide. Se borró la descarga y no se descomprimió nada."
fi
ok "SHA-512 verificado"

tar -xzf "${TOOLS}/${ARCHIVO}" -C "$TOOLS" || error "No se pudo descomprimir ${ARCHIVO}."
[ -x "${DESTINO}/bin/kafka-topics.sh" ] || error "Falta bin/kafka-topics.sh después de descomprimir."
ok "CLI de Kafka ${KAFKA_VERSION} lista en tools/${NOMBRE}"
