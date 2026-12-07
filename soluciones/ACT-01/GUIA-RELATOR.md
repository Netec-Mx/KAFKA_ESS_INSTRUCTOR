# ACT-01 Guía del relator, Recorrer el registro de eventos con la CLI

## Resumen

El alumno crea un topic, publica pagos y los lee con dos grupos distintos. Al terminar debe entender que en Kafka el evento permanece en el topic y que leer no lo borra. Cada grupo lleva su propia posición, la retoma al volver y solo un grupo sin posición confirmada lee desde el inicio con `--from-beginning`. Con eso arma tres diferencias con una cola tradicional apoyadas en sus propias salidas.

## Antes de la clase

Comprueba en tu equipo que Kafka responde en `127.0.0.1:32100` y que existen `datos/act01-pagos.txt` con 6 pagos y `datos/act01-pagos-tarde.txt` con 3. preparar.sh revisa las dos cosas y se detiene con `[ERROR]` si falta alguna.

El tiempo de preparar.sh no está medido en el RECORRIDO. Lo que sí está medido es la corrida automatizada de R1 a R8, que tomó 44 s sin contar el verificar intermedio. Un alumno que escribe los comandos y cambia de ventana tarda bastante más, y ese tiempo no está medido.

La práctica usa tres ventanas de Git Bash abiertas en la raíz del repositorio. Pide que las tengan listas antes de empezar, porque el paso 3 necesita dos consumidores abiertos a la vez.

## Paso a paso

### Antes de empezar

**Predicción correcta.** preparar.sh borra el topic `pagos-act01` y los grupos contabilidad, antifraude y auditoria si existen. En un equipo recién levantado no hay nada que borrar y solo sale la línea final.

**Salida real.**

```
$ bash practicas/ACT-01-registro-de-eventos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Se borra el grupo contabilidad y sus offsets
[INFO] Se borra el grupo antifraude y sus offsets
[INFO] Se borra el grupo auditoria y sus offsets
[INFO] Se borra el topic pagos-act01 y sus eventos
[OK] ACT-01 en su punto de partida. No existen el topic pagos-act01 ni los grupos contabilidad antifraude auditoria
```

Las líneas `[INFO]` aparecen solo si había algo de una corrida anterior. Lo que debe coincidir es la última línea con `[OK] ACT-01 en su punto de partida`.

**Qué preguntar al grupo.**
- ¿Por qué conviene partir con el topic y los grupos borrados?
- ¿Qué creen que guarda Kafka de un grupo además de su nombre?

### Paso 1. Crear el topic

**Predicción correcta.** La descripción muestra `PartitionCount: 3` y una línea por partición, la 0, la 1 y la 2. Todas tienen líder en el nodo 0 porque el laboratorio tiene un solo nodo. Una partición es un registro ordenado e independiente dentro del topic.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act01 --partitions 3 --replication-factor 1
Created topic pagos-act01.
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --describe --topic pagos-act01
Topic: pagos-act01	TopicId: 2o2iCRnGSSKNoOZCHiJnHQ	PartitionCount: 3	ReplicationFactor: 1	Configs: min.insync.replicas=1
	Topic: pagos-act01	Partition: 0	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
	Topic: pagos-act01	Partition: 1	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
	Topic: pagos-act01	Partition: 2	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
```

El `TopicId` cambia en cada corrida. Lo que debe coincidir es la cantidad de particiones y `ReplicationFactor: 1`.

**Qué preguntar al grupo.**
- ¿Qué significa que las tres particiones tengan el mismo líder?
- ¿Qué creen que pasaría con estas particiones si hubiera tres nodos?

### Paso 2. Publicar los primeros pagos

**Predicción correcta.** El archivo tiene 6 pagos, así que la suma de los tres valores es 6. Muchos alumnos predicen 2, 2 y 2. Sin clave, el productor llena una partición por lote, y con tan pocos eventos los 6 suelen caer juntos.

**Salida real.**

```
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01
pagos-act01:0:6
pagos-act01:1:0
pagos-act01:2:0
```

El reparto cambia de una corrida a otra. En esta corrida cayeron todos en la partición 0, y en otras corridas del RECORRIDO cayeron en otra. Lo que debe coincidir es que los tres valores suman 6. No corrijas a quien obtuvo otra partición.

Si quieres mostrar en pantalla en qué partición y offset quedó cada evento, el RECORRIDO tiene esta forma vigente, sin grupo para no tocar los de la práctica.

```
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --from-beginning --formatter-property print.partition=true --formatter-property print.offset=true --max-messages 3
Partition:0	Offset:0	{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
```

**Qué preguntar al grupo.**
- ¿Quién decidió la partición de cada evento si no había clave?
- ¿Por qué el valor de cada partición coincide con la cantidad de eventos que tiene?
- ¿Qué tendría que tener el evento para que el reparto fuera predecible?

### Paso 3. Leer con dos grupos distintos

**Predicción correcta.** Cada consumidor ve los 6 pagos, en el mismo orden dentro de la partición. El segundo no ve menos, porque cada grupo lleva su propia posición y leer no borra nada del topic.

**Salida real.**

```
[contabilidad] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group contabilidad --from-beginning
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude --from-beginning
----- terminal contabilidad -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
----- fin terminal contabilidad -----
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
----- fin terminal antifraude -----
```

Si los eventos quedaron en varias particiones, el orden entre particiones puede variar entre las dos ventanas. Lo que debe coincidir es el conjunto de los 6 id.

Si alguien ejecuta verificar.sh en este momento, puede ver algo que sorprende. En esta corrida contabilidad ya mostraba los 6 eventos y verificar decía que había leído 0.

```
$ bash practicas/ACT-01-registro-de-eventos/verificar.sh
[ERROR] El topic pagos-act01 tiene 6 eventos y se esperaban 9
        Pista. Falta publicar datos/act01-pagos-tarde.txt (R4).
[ERROR] El grupo contabilidad leyó 0 de 9 eventos (lag 6)
        Pista. Consuma con --group contabilidad --from-beginning (R3) y déjelo activo mientras publica act01-pagos-tarde.txt (R4).
[ERROR] El grupo antifraude leyó 6 de 9 eventos (lag 0)
        Pista. Vuelva a levantar el consumidor con --group antifraude y sin --from-beginning (R5).
[ERROR] No existe el grupo auditoria
        Pista. Consuma con --group auditoria --from-beginning (R7).

[ERROR] ACT-01 tiene 4 punto(s) pendiente(s)
```

verificar.sh mira los offsets confirmados, no lo que sale en pantalla. El consumidor de consola confirma de forma automática cada 5 segundos. Sirve para separar leer de confirmar.

**Qué preguntar al grupo.**
- En una cola tradicional, ¿cuántos eventos habría visto cada consumidor?
- ¿Qué representa un grupo, una persona, un proceso o una aplicación?
- ¿Por qué verificar puede decir 0 leídos si la ventana ya mostró 6?

### Paso 4. Detener antifraude y publicar más pagos

**Predicción correcta.** contabilidad sigue conectado y muestra los 3 pagos nuevos, con id terminados en 7, 8 y 9, en cerca de un segundo. antifraude no recibe nada mientras está detenido, pero los pagos quedan en el topic esperándolo. Al cerrar con Ctrl+C, antifraude imprime `Processed a total of 6 messages`.

**Salida real.**

```
[antifraude] Ctrl+C
----- terminal antifraude -----
Processed a total of 6 messages
----- fin terminal antifraude -----
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
[contabilidad] tiene 9 eventos, 1 s después de lanzar el productor
----- terminal contabilidad -----
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
----- fin terminal contabilidad -----
```

El tiempo de un segundo es de esta corrida. Puede variar un poco, lo que debe coincidir es que aparecen 3 líneas nuevas sin tocar la Ventana 2.

**Qué preguntar al grupo.**
- ¿Dónde están ahora los 3 pagos que antifraude no vio?
- ¿Tuvo que esperar el productor a que antifraude volviera?
- ¿Qué habría pasado en una cola con un solo consumidor activo?

### Paso 5. Volver a levantar antifraude

**Predicción correcta.** antifraude recibe exactamente los 3 pagos que se perdió, los terminados en 7, 8 y 9, y ninguno se repite. Su grupo había confirmado la posición 6 al cerrar con Ctrl+C y retoma desde ahí.

**Salida real.**

```
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] Ctrl+C
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 3 messages
```

**Qué preguntar al grupo.**
- ¿Cómo supo antifraude desde dónde seguir si el proceso era nuevo?
- ¿Qué pasaría si en vez de cerrarlo con Ctrl+C el proceso muriera de golpe?

### Paso 6. Releer contabilidad con --from-beginning

**Predicción correcta.** Al detenerlo, contabilidad imprime `Processed a total of 9 messages`. Al volver con `--from-beginning` no muestra nada, porque el grupo ya tiene offsets confirmados al final de cada partición. `--from-beginning` solo aplica a un grupo sin offsets. El describe muestra LAG 0 en las tres particiones y el consumidor activo en CONSUMER-ID.

**Salida real.**

```
[contabilidad] Ctrl+C
----- terminal contabilidad -----
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 9 messages
----- fin terminal contabilidad -----
[contabilidad] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group contabilidad --from-beginning
[contabilidad] eventos recibidos tras 12 s: 0
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group contabilidad

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
contabilidad    pagos-act01     0          6               6               0               console-consumer-8fa685d3-a47d-46bc-96e5-482f4218cc23 /10.244.0.1     console-consumer
contabilidad    pagos-act01     1          3               3               0               console-consumer-8fa685d3-a47d-46bc-96e5-482f4218cc23 /10.244.0.1     console-consumer
contabilidad    pagos-act01     2          0               0               0               console-consumer-8fa685d3-a47d-46bc-96e5-482f4218cc23 /10.244.0.1     console-consumer
[contabilidad] Ctrl+C
----- terminal contabilidad -----
Processed a total of 0 messages
```

El CONSUMER-ID cambia en cada corrida. Los valores de CURRENT-OFFSET por partición dependen del reparto del paso 2 y del paso 4. Lo que debe coincidir es que suman 9, que CURRENT-OFFSET es igual a LOG-END-OFFSET y que el consumidor muestra 0 eventos.

**Qué preguntar al grupo.**
- Si `--from-beginning` no sirvió aquí, ¿qué decide desde dónde lee un grupo?
- ¿Qué significan las columnas CURRENT-OFFSET, LOG-END-OFFSET y LAG con estos valores?

### Paso 7. Releer todo con un grupo nuevo

**Predicción correcta.** auditoria nunca ha leído, así que no tiene posición guardada. Con `--from-beginning` lee los 9 pagos, los 6 del paso 2 y los 3 del paso 4, aunque los otros dos grupos ya los leyeron.

**Salida real.**

```
[auditoria] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group auditoria --from-beginning
[auditoria] Ctrl+C
----- terminal auditoria -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 9 messages
```

**Qué preguntar al grupo.**
- ¿Por qué el mismo `--from-beginning` dio 0 eventos en el paso 6 y 9 aquí?
- ¿Para qué le serviría a un banco poder releer los pagos con una aplicación nueva?

### Paso 8. Revisar los tres grupos

**Predicción correcta.** Los tres grupos terminan sin miembros activos y con LAG 0 en todas las particiones. Como los tres leyeron el mismo topic hasta el final, tienen los mismos CURRENT-OFFSET por partición.

**Salida real.**

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group contabilidad

Consumer group 'contabilidad' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
contabilidad    pagos-act01     0          6               6               0               -               -               -
contabilidad    pagos-act01     1          3               3               0               -               -               -
contabilidad    pagos-act01     2          0               0               0               -               -               -
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude

Consumer group 'antifraude' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
antifraude      pagos-act01     0          6               6               0               -               -               -
antifraude      pagos-act01     1          3               3               0               -               -               -
antifraude      pagos-act01     2          0               0               0               -               -               -
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group auditoria

Consumer group 'auditoria' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
auditoria       pagos-act01     0          6               6               0               -               -               -
auditoria       pagos-act01     1          3               3               0               -               -               -
auditoria       pagos-act01     2          0               0               0               -               -               -
```

Los valores por partición son los de esta corrida y dependen del reparto. Lo que debe coincidir es que los tres grupos muestran los mismos valores, que suman 9 y que todos los LAG son 0.

**Qué preguntar al grupo.**
- ¿Cuántas copias de los pagos hay en Kafka si tres grupos los leyeron?
- ¿Qué vería un grupo nuevo que se creara mañana?

## Errores típicos

**preparar.sh se detiene sin borrar nada.** El alumno ve `[ERROR] El grupo contabilidad tiene 1 consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita.` o lo mismo con otro grupo. La causa es que dejó abierto un consumidor de una corrida anterior. La solución es cerrar con Ctrl+C las ventanas de consumidores y repetir preparar.sh. restaurar.sh se detiene por la misma razón, porque empieza llamando a preparar.sh.

**--from-beginning no relee en el paso 6.** El alumno cree que el comando falló porque no aparece nada. No es un error. El grupo contabilidad ya tiene offsets confirmados y `--from-beginning` solo aplica a un grupo sin offsets. Para releer se usa un grupo nuevo, como en el paso 7, o se reposicionan los offsets, que se ve en otra práctica.

**Consumidor sin --group que no retoma.** Si en el paso 5 el alumno omite `--group antifraude`, el consumidor entra con un grupo nuevo sin posición, empieza en el final y no muestra los 3 pagos. La solución es cerrarlo con Ctrl+C y ejecutar el comando completo de la guía.

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
```

**Un archivo publicado dos veces.** verificar.sh muestra `Se publicó algún archivo más de una vez. Ejecute preparar.sh y empiece de nuevo.` porque el topic tiene más de 9 eventos. Pasa cuando el alumno repite el productor. Un evento publicado no se puede quitar del topic, así que la solución es preparar.sh y empezar de nuevo, o restaurar.sh si no hay tiempo.

**El consumidor muere de golpe en vez de cerrar en orden.** Si la ventana se cierra o el proceso muere sin Ctrl+C, no aparece la línea `Processed a total of ... messages`. En la ventana de Git Bash del escritorio, Ctrl+C cierra en orden al consumidor de consola, que imprime `Processed a total of N messages`. Si la línea no salió, el proceso no se cerró con Ctrl+C. El RECORRIDO lo simuló con kill -9 y hay tres casos.
- Si llevaba más de 5 s sin eventos nuevos, la posición ya estaba confirmada y al volver recibe lo mismo que con Ctrl+C.
- Si murió después de leer pagos nuevos y antes del siguiente commit automático, al volver los recibe otra vez. Es entrega al menos una vez.
- Si murió antes del primer commit, el grupo queda sin offsets.

En el último caso, al volver sin `--from-beginning` el consumidor arranca en el final. Además, el consumidor muerto sigue en el grupo y conserva las particiones durante unos 45 s, lo que dura `session.timeout.ms` por defecto. En ese lapso el nuevo no recibe nada.

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
antifraude      pagos-act01     0          -               6               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
antifraude      pagos-act01     1          -               0               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
antifraude      pagos-act01     2          -               0               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] eventos recibidos tras 12 s: 0
```

```
kill -9 tras leer 6 eventos
t=0 s  antifraude vuelve sin --from-beginning
t=1 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=42 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=46 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 0
t=47 s  se publica act01-pagos-tarde.txt, con un solo miembro y 3 particiones asignadas
t=51 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
```

La solución es esperar unos 45 s. Si el describe muestra `-` en CURRENT-OFFSET, el grupo no tiene posición y el comando del paso 3 con `--from-beginning` sí lee desde el inicio.

**verificar.sh dice que contabilidad leyó 0 aunque la ventana muestra los pagos.** Es el estado intermedio del paso 3. El consumidor de consola confirma cada 5 s y verificar.sh mira lo confirmado. Basta esperar unos segundos y volver a ejecutarlo.

**Topic mal escrito.** Si el alumno escribe mal `pagos-act01` en el productor, el topic no se crea solo porque la creación automática está apagada. La CLI tarda 60 s en decir que el topic no existe y parece colgada. La solución es esperar el error o cerrar con Ctrl+C y corregir el nombre.

**Scripts de Apache con espacios en la ruta.** Si el alumno copia un comando de internet con `bin/kafka-topics.sh` o con la ruta de tools/, falla cuando la ruta del repositorio tiene espacios. Siempre se usan los envoltorios de cli/, como en la guía.

**--property obsoleto.** Si el alumno trae ejemplos de internet para ver partición y offset, la CLI 4.2.1 avisa que `--property` está obsoleto. Funciona, pero la forma vigente es `--formatter-property`. Ojo con el primer comando, que además usa el grupo auditoria y le deja offsets confirmados.

```
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group auditoria --from-beginning --property print.partition=true --property print.offset=true --max-messages 3
Option --property is deprecated and will be removed in a future version. Use --formatter-property instead.
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --from-beginning --formatter-property print.partition=true --formatter-property print.offset=true --max-messages 3
Partition:0	Offset:0	{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
```

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Particiones del topic | | 3 particiones, 0, 1 y 2, todas con líder en el nodo 0 |
| 2. Eventos en cada partición | | Suman 6. En el RECORRIDO 6, 0 y 0. El reparto cambia por corrida, lo que debe coincidir es la suma |
| 3. Eventos que ve contabilidad | | Los 6 pagos, id terminados en 1 a 6 |
| 3. Eventos que ve antifraude | | Los mismos 6 pagos. No ve menos porque contabilidad ya los leyó |
| 4. Lo que ve contabilidad con los pagos nuevos | | 3 líneas nuevas, id terminados en 7, 8 y 9, en cerca de un segundo |
| 5. Eventos que recibe antifraude al volver | | Los 3 pagos del paso 4, `Processed a total of 3 messages`, sin repetir ninguno |
| 6. Lo que muestra contabilidad con --from-beginning | | 0 líneas. El grupo ya tenía offsets confirmados. Antes de volver a lanzarlo mostró `Processed a total of 9 messages` |
| 7. Eventos que lee auditoria | | Los 9 pagos, `Processed a total of 9 messages`, igual al total publicado |
| 8. Lag de cada grupo | | 0 en todas las particiones de los tres grupos |

**Posición de los grupos al final, paso 8**

| Grupo | Partición 0 CURRENT-OFFSET y LAG | Partición 1 CURRENT-OFFSET y LAG | Partición 2 CURRENT-OFFSET y LAG |
|---|---|---|---|
| contabilidad | 6 y 0 | 3 y 0 | 0 y 0 |
| antifraude | 6 y 0 | 3 y 0 | 0 y 0 |
| auditoria | 6 y 0 | 3 y 0 | 0 y 0 |

Los valores de la tabla son los del RECORRIDO. En otra corrida los 6 y los 3 pueden estar en otras particiones. Lo que debe coincidir es que las tres filas son iguales, que cada fila suma 9 y que todos los LAG son 0.

**Salidas de la CLI.** Deben estar las de los pasos 2, 3, 5, 6, 7 y 8. Revisa que el paso 3 tenga las dos ventanas, que el paso 5 termine en `Processed a total of 3 messages` y que el paso 7 termine en `Processed a total of 9 messages`.

**Preguntas**

1. ¿Por qué antifraude no vio los pagos del paso 4 mientras estaba detenido, y qué recibió al volver?

   No los vio porque no había un proceso leyendo. Los pagos quedaron guardados en el topic. Al cerrar con Ctrl+C el grupo confirmó su posición, y al volver retomó desde ella y recibió exactamente los 3 pagos del paso 4, sin repetir los 6 anteriores.

2. ¿Por qué `--from-beginning` dio un resultado distinto en el paso 6 y en el paso 7?

   `--from-beginning` solo aplica cuando el grupo no tiene posición confirmada. contabilidad ya tenía offsets al final de cada partición y siguió desde ahí, sin eventos nuevos. auditoria era un grupo nuevo, sin posición, y empezó por el primer evento de cada partición.

3. Escribe tres diferencias entre Kafka y una cola tradicional. Apoya cada una en una salida que anotaste.

   Se aceptan diferencias bien apoyadas aunque no sean estas. Las que se esperan son tres.
   - Leer no borra. En una cola el mensaje sale al consumirse. Aquí auditoria leyó los 9 pagos en el paso 7 después de que los otros dos grupos ya los habían leído.
   - Cada aplicación recibe todo. En una cola los consumidores se reparten los mensajes. Aquí contabilidad y antifraude recibieron los mismos 6 pagos en el paso 3, cada uno con su grupo.
   - La posición la lleva el consumidor y se puede retomar o volver atrás. antifraude retomó en el paso 5 donde quedó, y el describe del paso 8 muestra la posición de cada grupo sobre el mismo topic.

   Una respuesta sin una salida que la respalde no cumple el criterio de logro.

## Criterio de logro

**Entregable.** Bitácora con las predicciones previas, las salidas de la CLI y una explicación de tres diferencias entre Kafka y una cola tradicional basadas en lo observado.

**Criterio de logro.** Las salidas muestran los dos consumidores leyendo los mismos eventos, la reanudación del consumidor detenido y la relectura desde el inicio, y las diferencias se apoyan en esas salidas.

La parte técnica se comprueba con verificar.sh, en la sección Revisar el avance de la guía del alumno. El script no cambia nada. Revisa que el topic tenga 9 eventos y que cada uno de los tres grupos haya confirmado 9 con lag 0. La práctica está completa cuando la última línea dice `[OK] ACT-01 completa`. El RECORRIDO no trae la salida de verificar.sh en verde, solo la del estado intermedio que aparece en el paso 3.

verificar.sh no revisa la bitácora. Las predicciones, la comparación de las dos ventanas del paso 3 y las tres diferencias se revisan leyendo el entregable.

## Si el grupo se atrasa

Los pasos que más se prestan para mostrar en pantalla son el 6, el 7 y el 8. Ya se entendió la idea central en los pasos 3 a 5, y lo que queda es contrastar `--from-beginning` con y sin posición y leer el describe. Puedes proyectar las salidas de este documento y pedir que respondan las preguntas 2 y 3 con ellas. Los pasos 3, 4 y 5 conviene que cada alumno los haga, porque son la base del criterio de logro.

restaurar.sh deja la práctica en el estado final que comprueba verificar.sh. Primero llama a preparar.sh, que borra el topic `pagos-act01` y los grupos contabilidad, antifraude y auditoria, así que el alumno pierde lo que hizo en ACT-01. Después crea el topic con 3 particiones, publica los dos archivos de datos y hace que cada grupo lea los 9 eventos. Termina comprobando que cada grupo quedó con 9 leídos y lag 0. Se detiene si algún grupo tiene un consumidor conectado, así que antes hay que cerrar todas las ventanas de consumidores con Ctrl+C. Su salida no está en el RECORRIDO.

Úsalo cuando un alumno no alcanzó a terminar y debe seguir con ACT-02, o cuando su estado quedó roto, por ejemplo con un archivo publicado dos veces. Lo que debe ver al final es la línea `[OK] ACT-01 restaurada en su estado final`.
