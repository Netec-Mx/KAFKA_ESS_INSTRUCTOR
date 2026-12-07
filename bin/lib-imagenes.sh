# Imágenes del entorno, leídas de los manifiestos de infra/ para no repetir las etiquetas.
# Lo cargan levantar.sh y precargar.sh, que definen INFRA. Cada función imprime una imagen.

imagen_nodo() { tr -d '\r' < "${INFRA}/kind/kind-config.yaml" | awk '$1=="image:" {print $2; exit}'; }
imagen_operador() { tr -d '\r' < "${INFRA}/strimzi/strimzi-cluster-operator-1.2.0.yaml" | awk '$1=="image:" && $2 ~ /\/operator:/ {print $2; exit}'; }
# La que Strimzi asocia a la versión de Kafka pedida en kafka.yaml.
imagen_kafka() {
  v="$(tr -d '\r' < "${INFRA}/kafka/kafka.yaml" | awk '$1=="version:" {print $2; exit}')"
  tr -d '\r' < "${INFRA}/strimzi/strimzi-cluster-operator-1.2.0.yaml" | awk -v v="${v}=" 'index($1, v)==1 {print substr($1, length(v)+1); exit}'
}
imagen_bridge() { tr -d '\r' < "${INFRA}/strimzi/strimzi-cluster-operator-1.2.0.yaml" | awk '$1=="value:" && $2 ~ /\/kafka-bridge:/ {print $2; exit}'; }

# Las que corren dentro del nodo, una por línea.
imagenes_strimzi() { imagen_operador; imagen_kafka; imagen_bridge; }
