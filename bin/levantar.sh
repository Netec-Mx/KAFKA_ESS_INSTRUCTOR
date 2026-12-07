#!/usr/bin/env bash
# Levanta el entorno del curso. Clúster kind "pagos", Strimzi 1.2.0, Kafka 4.2.1
# y HTTP Bridge. Se puede repetir. Si algo ya existe, lo deja como está y sigue.
set -u

CLUSTER="pagos"
CTX="kind-${CLUSTER}"
NODO="${CLUSTER}-control-plane"
NS="kafka"
PUERTOS="32100 32101 32180"
PUERTO_BOOTSTRAP="32100"
PUERTO_BRIDGE="32180"

RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
INFRA="${RAIZ}/infra"

info()  { echo "[INFO] $*"; }
ok()    { echo "[OK] $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }
kc()    { kubectl --context "$CTX" "$@"; }

. "${RAIZ}/bin/lib-imagenes.sh"

puerto_ocupado() {
  (exec 3<>"/dev/tcp/127.0.0.1/$1") >/dev/null 2>&1
}

inicio=$(date +%s)

# 1. Herramientas
command -v docker  >/dev/null 2>&1 || error "No se encontró docker."
command -v kind    >/dev/null 2>&1 || error "No se encontró kind."
command -v kubectl >/dev/null 2>&1 || error "No se encontró kubectl."
docker info >/dev/null 2>&1 || error "Docker no responde. Inicie Docker Desktop y repita."
ok "Docker, kind y kubectl disponibles"

# 2. Clúster
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  info "El clúster ${CLUSTER} ya existe"
  if [ "$(docker inspect -f '{{.State.Running}}' "$NODO" 2>/dev/null)" != "true" ]; then
    info "El nodo ${NODO} está detenido, se inicia"
    docker start "$NODO" >/dev/null || error "No se pudo iniciar ${NODO}."
  fi
else
  for p in $PUERTOS; do
    if puerto_ocupado "$p"; then
      error "El puerto ${p} está ocupado. Libérelo antes de crear el clúster."
    fi
  done
  ok "Puertos ${PUERTOS} libres"
  ctx_previo="$(kubectl config current-context 2>/dev/null || true)"
  info "Creando el clúster ${CLUSTER}"
  kind create cluster --config "${INFRA}/kind/kind-config.yaml" || error "kind no pudo crear el clúster."
  # kind cambia el contexto actual. Se devuelve el que había para no afectar otros proyectos.
  if [ -n "$ctx_previo" ] && [ "$ctx_previo" != "$CTX" ]; then
    kubectl config use-context "$ctx_previo" >/dev/null && info "Contexto actual de kubectl devuelto a ${ctx_previo}"
  fi
fi
kc get nodes >/dev/null 2>&1 || {
  info "Esperando a que responda la API del clúster"
  n=0
  until kc get nodes >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -gt 60 ] && error "La API del clúster no responde."
    sleep 2
  done
}
kc wait node --all --for=condition=Ready --timeout=180s >/dev/null || error "El nodo no quedó Ready."
ok "Clúster ${CLUSTER} listo, contexto ${CTX}"

# 3. Imágenes que ya estén en Docker. Cada una se copia al nodo para que no se descargue. Si
# falta alguna, Kubernetes la descarga de la red.
copiar_al_nodo() ( set -o pipefail; docker save "$1" | docker exec -i "$NODO" ctr -n k8s.io images import - >/dev/null )
for img in $(imagenes_strimzi); do
  if docker exec "$NODO" crictl inspecti -q "$img" >/dev/null 2>&1; then
    info "Ya está en el nodo ${img}"
  elif ! docker image inspect "$img" >/dev/null 2>&1; then
    info "No está en Docker y se descargará de la red ${img}"
  elif copiar_al_nodo "$img" && docker exec "$NODO" crictl inspecti -q "$img" >/dev/null 2>&1; then
    ok "Copiada de Docker al nodo ${img}"
  else
    info "No se pudo copiar al nodo y se descargará de la red ${img}"
  fi
done

# 4. Strimzi
kc create namespace "$NS" --dry-run=client -o yaml | kc apply -f - >/dev/null || error "No se pudo crear el namespace ${NS}."
info "Instalando Strimzi 1.2.0 en el namespace ${NS}"
kc apply --server-side --force-conflicts -n "$NS" \
  -f "${INFRA}/strimzi/strimzi-cluster-operator-1.2.0.yaml" >/dev/null || error "No se pudo instalar Strimzi."
kc -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s >/dev/null || error "El operador de Strimzi no quedó disponible."
ok "Operador de Strimzi disponible"

# 5. Kafka
info "Aplicando Kafka pagos"
kc apply -f "${INFRA}/kafka/kafka-nodepool.yaml" -f "${INFRA}/kafka/kafka.yaml" >/dev/null || error "No se pudo aplicar Kafka."
info "Esperando a que Kafka quede Ready, puede tardar unos minutos"
kc -n "$NS" wait kafka/pagos --for=condition=Ready --timeout=600s >/dev/null || {
  kc -n "$NS" get kafka pagos -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason} {.message}{"\n"}{end}' >&2
  error "Kafka no quedó Ready."
}
ok "Kafka pagos Ready"

# 6. HTTP Bridge
info "Aplicando HTTP Bridge puente"
kc apply -f "${INFRA}/bridge/kafka-bridge.yaml" -f "${INFRA}/bridge/bridge-nodeport.yaml" >/dev/null || error "No se pudo aplicar el Bridge."
kc -n "$NS" wait kafkabridge/puente --for=condition=Ready --timeout=300s >/dev/null || error "El Bridge no quedó Ready."
# /healthy y /ready viven en el puerto de gestión 8081, que no se expone. Desde el host
# se usa GET /, que responde 200 con la versión del Bridge.
n=0
until curl -fsS "http://127.0.0.1:${PUERTO_BRIDGE}/" >/dev/null 2>&1; do
  n=$((n + 1)); [ "$n" -gt 30 ] && error "El Bridge no responde en 127.0.0.1:${PUERTO_BRIDGE}."
  sleep 2
done
ok "HTTP Bridge puente Ready y respondiendo"

fin=$(date +%s)
echo
ok "Entorno listo en $((fin - inicio)) s"
echo "  Bootstrap de Kafka   127.0.0.1:${PUERTO_BOOTSTRAP}"
echo "  URL del HTTP Bridge  http://127.0.0.1:${PUERTO_BRIDGE}"
echo "  Contexto de kubectl  ${CTX}"
