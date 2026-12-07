<a href="https://netec.com">
  <img src="https://static.wixstatic.com/media/96edd2_934dddb3230b4b16b1d1c56c51143738~mv2.png" alt="Logo de Netec" width="300"/>
</a>

# Apache Kafka para desarrolladores .NET

## Plataforma de laboratorios

Te damos la bienvenida a la **plataforma de laboratorios** del curso **Apache Kafka para desarrolladores .NET**. Aquí podrás explorar diferentes tecnologías a través de prácticas guiadas. ¡Desarrolla tus habilidades y lleva tus conocimientos al siguiente nivel!

Todas las prácticas siguen un mismo caso ficticio, una entidad financiera que registra pagos, y se realizan en la máquina virtual del curso con Apache Kafka 4.2 en modo KRaft desplegado con Strimzi 1.2.0, .NET 10 y Confluent.Kafka 2.16. Antes de comenzar, revisa la [Guía de configuración del entorno](Setup_Guide.md).

## Lista de laboratorios

Cada uno de estos laboratorios está diseñado para ofrecerte una experiencia práctica. Haz clic en los enlaces para comenzar.

## Capítulo 1. El paradigma de Kafka

### [Práctica 1. Recorrer el registro de eventos con la CLI](Capitulo01/README.md)

  - **Descripción**: El participante crea un topic de pagos, publica una serie de eventos con el productor de consola y los lee con dos consumidores de consola, cada uno con su propio grupo. Comprueba que ambos reciben todos los eventos, detiene uno, publica más eventos y verifica que al volver retoma donde quedó. Por último relee el topic desde el inicio y contrasta lo observado con lo que habría ocurrido en una cola tradicional.
  - ⏱️ **Duración estimada**: 45 min.

## Capítulo 2. Topics, particiones, claves y offsets

### [Práctica 2. Comprobar el efecto de claves, particiones y grupos de consumidores](Capitulo02/README.md)

  - **Descripción**: El participante crea un topic de pagos con tres particiones y publica eventos con el número de cuenta como clave. Predice y comprueba partición y orden por cuenta, y repite sin clave publicando un volumen suficiente desde un archivo con el productor de consola, para observar que el particionador sticky agrupa los eventos por lotes en una partición antes de cambiar a otra. Levanta uno, dos y cuatro consumidores del mismo grupo y observa el reparto y la falta de asignación del cuarto. Finalmente mide lag con la CLI y reposiciona el grupo. Con datos proporcionados de mensajes por segundo en hora pico y tamaño medio, calcula el throughput pico en mensajes/s y MB/s como preparación para dimensionar particiones en ACT-04.
  - ⏱️ **Duración estimada**: 67 min.

## Capítulo 3. Clientes .NET con C#

### [Práctica 3. Conectar un productor C#/.NET con un consumidor C#/.NET](Capitulo03/README_Practica03.md)

  - **Descripción**: El participante recibe un productor C#/.NET y un consumidor C#/.NET preparados. Completa su configuración para el entorno, publica pagos en JSON con el número de cuenta como clave y los procesa desde .NET. Revisa la configuración de ProducerConfig en Confluent.Kafka, donde acks no se fija y el cliente aplica all por defecto, y la idempotencia se activa de forma explícita, analiza qué se perdería con acks igual a 1, que además exige desactivar la idempotencia y observa con la CLI los offsets y el grupo de consumidores. Configura además el particionador murmur2_random, que no es el predeterminado del cliente, para que cada cuenta caiga en la misma partición que cuando publican el HTTP Bridge o la CLI.
  - ⏱️ **Duración estimada**: 50 min.

### [Práctica 4. Escalar el consumo y estimar el número de particiones](Capitulo03/README_Practica04.md)

  - **Descripción**: El participante levanta dos y luego tres instancias del consumidor .NET en el mismo grupo sobre un topic de tres particiones, mientras el productor .NET publica continuamente. Observa con la CLI las reasignaciones al sumar y detener instancias y compara auto.offset.reset con un grupo nuevo. A partir del throughput pico estimado en ACT-02 y de las capacidades de producción y de consumo por partición suministradas para el ejercicio, calcula un mínimo inicial de particiones (redondeando hacia arriba), contrasta el límite de consumidores activos con el número de particiones y explica cómo ajustar la estimación tras medir lag y rendimiento, considerando que agregar particiones después cambia la partición de muchas claves. Tiene en cuenta además que las claves con distribución desigual pueden limitar la capacidad efectiva.
  - ⏱️ **Duración estimada**: 44 min.

## Capítulo 4. Errores, reproceso y sistemas sin cliente Kafka

### [Práctica 5. Provocar fallas en el consumidor sin perder pagos](Capitulo04/README_Practica05.md)

  - **Descripción**: Con la confirmación automática de offsets desactivada, el participante interrumpe el consumidor de forma abrupta en medio de un lote y lo reinicia. Observa qué eventos se reprocesan y por qué, compara con la confirmación automática, que en .NET puede dar un evento por leído antes de procesarlo, y ajusta el procesamiento para que un duplicado no altere el resultado. Luego el productor publica, entre pagos válidos, algunos eventos con un formato incorrecto, y el participante modifica el consumidor para que registre cada evento inválido en un topic de errores y continúe con el siguiente.
  - ⏱️ **Duración estimada**: 63 min.

### [Práctica 6. Publicar desde un sistema legado por HTTP](Capitulo04/README_Practica06.md)

  - **Descripción**: Un sistema de pagos legado, simulado con un script que solo puede hacer llamadas HTTP, debe informar los pagos que registra. El participante los publica en el topic de pagos a través del HTTP Bridge, con la clave en formato de texto, comprueba con la CLI que llegan con su clave y verifica que el consumidor .NET, con los ajustes de ACT-05, los procesa junto con los del productor .NET.
  - ⏱️ **Duración estimada**: 25 min.

## Material del instructor

- `soluciones/` tiene, para cada práctica, la guía del relator y el recorrido verificado con la salida real de
  una corrida. El índice está en [soluciones/README.md](soluciones/README.md).
- `bin/corrida-completa.sh` prueba el curso entero desde cero y muestra el resultado y el tiempo de cada
  fase. Borra el clúster `pagos` con sus topics, eventos y offsets, y los archivos `mi-*.json` de las prácticas.

---

## 📬 **Contacto y más información**

Si tienes alguna pregunta o necesitas más detalles, no dudes en [contactarnos](mailto:soporte@netec.com). También puedes encontrar más recursos en nuestra [página](https://netec.com).

---

¡Gracias por visitar nuestra plataforma! No olvides revisar todos los laboratorios y comenzar tu viaje de aprendizaje hoy mismo.
