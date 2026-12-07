#!/usr/bin/env bash
# Equivale a tools/kafka_2.13-4.2.1/bin/kafka-consumer-groups.sh, que llama a org.apache.kafka.tools.consumer.group.ConsumerGroupCommand.
# Funciona desde cualquier carpeta y con espacios en la ruta.
. "$(dirname "${BASH_SOURCE[0]}")/lib-cli.sh" || exit 1
cli_ejecutar org.apache.kafka.tools.consumer.group.ConsumerGroupCommand -Xmx256M "$@"
