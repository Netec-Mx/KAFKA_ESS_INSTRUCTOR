# ACT-01 · Recorrido verificado

Material del instructor. Cada bloque es la salida real, sin editar, de una corrida
hecha el 27 de noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1 y los
envoltorios de cli/. Los comandos se escriben desde la raíz del repo.

Cada consumidor corrió en su propia terminal. En este registro, una terminal es un
proceso aparte cuya salida se muestra entre las marcas `----- terminal` y
`----- fin terminal`. "Ctrl+C" se envió como SIGINT, que es lo que manda la
terminal al presionarlo. La línea `<<< t=... >>>` marca los segundos desde R1.

## Punto de partida

```
$ bash practicas/ACT-01-registro-de-eventos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Se borra el grupo contabilidad y sus offsets
[INFO] Se borra el grupo antifraude y sus offsets
[INFO] Se borra el grupo auditoria y sus offsets
[INFO] Se borra el topic pagos-act01 y sus eventos
[OK] ACT-01 en su punto de partida. No existen el topic pagos-act01 ni los grupos contabilidad antifraude auditoria
```

## Recorrido R1 a R8

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act01 --partitions 3 --replication-factor 1
Created topic pagos-act01.
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --describe --topic pagos-act01
Topic: pagos-act01	TopicId: 2o2iCRnGSSKNoOZCHiJnHQ	PartitionCount: 3	ReplicationFactor: 1	Configs: min.insync.replicas=1
	Topic: pagos-act01	Partition: 0	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
	Topic: pagos-act01	Partition: 1	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
	Topic: pagos-act01	Partition: 2	Leader: 0	Replicas: 0	Isr: 0	Elr: 	LastKnownElr: 
```

### R2

```

<<< t=1 s >>>
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01
pagos-act01:0:6
pagos-act01:1:0
pagos-act01:2:0
```

### R3

```

<<< t=3 s >>>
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

### Estado intermedio, verificar.sh después de R3 (no cuenta en el tiempo)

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

### R4

```

<<< t=14 s >>>
[antifraude] Ctrl+C
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
Processed a total of 6 messages
----- fin terminal antifraude -----
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
[contabilidad] tiene 9 eventos, 1 s después de lanzar el productor
----- terminal contabilidad -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
----- fin terminal contabilidad -----
```

### R5

```

<<< t=15 s >>>
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] Ctrl+C
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 3 messages
----- fin terminal antifraude -----
```

### R6

```

<<< t=27 s >>>
[contabilidad] Ctrl+C
----- terminal contabilidad -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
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
----- fin terminal contabilidad -----
```

### R7

```

<<< t=41 s >>>
[auditoria] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group auditoria --from-beginning
[auditoria] Ctrl+C
----- terminal auditoria -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 9 messages
----- fin terminal auditoria -----
```

### R8

```

<<< t=48 s >>>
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

### Tiempo R1 a R8: 44 s (sin contar 7 s del verificar intermedio)

```
```

## Lo que muestra cada paso

**R1.** El topic nace con 3 particiones, todas con líder en el nodo 0.

**R2.** El productor de consola no imprime nada cuando todo sale bien.
`kafka-get-offsets.sh` muestra que los 6 eventos cayeron todos en la misma
partición. Sin clave, el particionador pegajoso (sticky) llena una partición por
lote, y con tan pocos eventos se ve un solo destino. En otra corrida puede ser
otra partición, como pasó en las variantes. Es la trampa 4.

**R3.** Los dos grupos reciben los mismos 6 eventos. Cada grupo lleva su propia
posición, y leer no borra nada del topic.

**Estado intermedio.** verificar.sh mira los offsets confirmados, no lo que se ve
en pantalla. En esta corrida, contabilidad ya mostraba los 6 eventos, pero aún no
había confirmado ninguno (`leyó 0 de 9`), y antifraude sí (`leyó 6 de 9`). El
consumidor de consola confirma automáticamente cada 5 segundos. Sirve para
explicar la diferencia entre leer y confirmar.

**R4.** Ctrl+C cierra antifraude en orden e imprime `Processed a total of 6 messages`.
contabilidad, que sigue activo, recibe los 3 nuevos un segundo después de lanzar
el productor.

**R5.** antifraude vuelve sin --from-beginning y recibe exactamente los 3 que se
perdió. Ningún evento se repite.

**R6.** Volver con --from-beginning no relee nada, porque el grupo ya tiene offsets
confirmados (6, 3 y 0, todos en el final). --from-beginning solo vale para un grupo
sin offsets. Es la trampa 8.

**R7.** Un grupo nuevo, auditoria, sí lee los 9 desde el principio. La relectura se
logra con un grupo distinto, o reposicionando offsets, que es tema de otra práctica.

**R8.** Los tres grupos terminan con lag 0 y sin miembros activos.

**Tiempo.** R1 a R8 tomaron 44 s en esta corrida automatizada, sin contar los 7 s
del verificar intermedio. Un alumno que escribe los comandos y cambia de terminal
tardará bastante más. Ese tiempo no se midió aquí.

## V1 · antifraude detenido con kill -9 en vez de Ctrl+C

Cada caso parte de preparar.sh y del topic con act01-pagos.txt.

### V1. Como R4, pero antifraude se detiene con kill -9 tras unos segundos leyendo

```
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude --from-beginning
[antifraude] leyó 6 y lleva 7 s sin eventos nuevos
[antifraude] kill -9
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
----- fin terminal antifraude -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
antifraude      pagos-act01     0          6               6               0               console-consumer-e9720b54-4c28-496c-9a09-22c150920dc7 /10.244.0.1     console-consumer
antifraude      pagos-act01     1          0               0               0               console-consumer-e9720b54-4c28-496c-9a09-22c150920dc7 /10.244.0.1     console-consumer
antifraude      pagos-act01     2          0               0               0               console-consumer-e9720b54-4c28-496c-9a09-22c150920dc7 /10.244.0.1     console-consumer
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] Ctrl+C
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 3 messages
----- fin terminal antifraude -----

```

### V1-bis. antifraude lee los 3 nuevos y se mata con kill -9 antes de 5 s

```
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude --from-beginning
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
[antifraude] kill -9
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
----- fin terminal antifraude -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
antifraude      pagos-act01     0          0               0               0               console-consumer-0f69f464-4a07-4268-8bb3-95be12aafab4 /10.244.0.1     console-consumer
antifraude      pagos-act01     1          0               3               3               console-consumer-0f69f464-4a07-4268-8bb3-95be12aafab4 /10.244.0.1     console-consumer
antifraude      pagos-act01     2          6               6               0               console-consumer-0f69f464-4a07-4268-8bb3-95be12aafab4 /10.244.0.1     console-consumer
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] Ctrl+C
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 3 messages
----- fin terminal antifraude -----

```

### V1-ter. antifraude se mata con kill -9 apenas lee los 6, antes del primer commit

```
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude --from-beginning
[antifraude] kill -9
----- terminal antifraude -----
{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":45000.00,"moneda":"COP","fecha":"2026-11-27T08:03:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":310250.75,"moneda":"COP","fecha":"2026-11-27T08:04:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000006","cuenta":"CTA-1003","monto":7800.00,"moneda":"COP","fecha":"2026-11-27T08:05:00-05:00"}
----- fin terminal antifraude -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
antifraude      pagos-act01     0          -               6               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
antifraude      pagos-act01     1          -               0               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
antifraude      pagos-act01     2          -               0               -               console-consumer-b9963ab4-b87f-41d5-9b39-193f60b07698 /10.244.0.1     console-consumer
[antifraude] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
[antifraude] eventos recibidos tras 12 s: 0
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
[antifraude] Ctrl+C
----- terminal antifraude -----
Processed a total of 0 messages
----- fin terminal antifraude -----

```


### V1-ter repetido con la línea de tiempo del grupo

Para confirmar por qué V1-ter no recibió nada, se repitió registrando cada 3 s los
miembros del grupo y cuántas particiones tiene cada uno, entre paréntesis.
```
kill -9 tras leer 6 eventos
t=0 s  antifraude vuelve sin --from-beginning
t=1 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=5 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=9 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=13 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=17 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=21 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=25 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=29 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=33 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=38 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=42 s  miembros: console-consumer-e64134c6(0) console-consumer-d442d4c3(3)   eventos recibidos: 0
t=46 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 0
t=47 s  se publica act01-pagos-tarde.txt, con un solo miembro y 3 particiones asignadas
t=51 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=55 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=59 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=63 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=67 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=71 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
t=75 s  miembros: console-consumer-e64134c6(3)   eventos recibidos: 3
--- terminal antifraude
{"id":"a0100000-0000-4000-8000-000000000007","cuenta":"CTA-1001","monto":520000.00,"moneda":"COP","fecha":"2026-11-27T08:10:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000008","cuenta":"CTA-1003","monto":66300.20,"moneda":"COP","fecha":"2026-11-27T08:11:00-05:00"}
{"id":"a0100000-0000-4000-8000-000000000009","cuenta":"CTA-1002","monto":2500000.00,"moneda":"COP","fecha":"2026-11-27T08:12:00-05:00"}
Processed a total of 3 messages

Consumer group 'antifraude' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
antifraude      pagos-act01     0          0               0               0               -               -               -
antifraude      pagos-act01     1          6               6               0               -               -               -
antifraude      pagos-act01     2          3               3               0               -               -               -
```

### Conclusión de V1

- **V1, el caso de R4.** No relee nada. Cuando llegó el kill -9, antifraude llevaba
  más de 5 segundos sin eventos nuevos, así que el offset 6 ya estaba confirmado.
  Al volver recibe solo los 3 nuevos, igual que con Ctrl+C. La diferencia no se ve
  en los eventos sino en el grupo. Tras kill -9, el consumidor muerto sigue
  registrado hasta que vence su sesión (`describe` lo muestra con su CONSUMER-ID),
  y mientras tanto conserva sus particiones. La línea de tiempo de V1-ter muestra
  que esa espera es de unos 45 s.
- **V1-bis.** Si el kill -9 llega antes del siguiente commit automático, se releen
  los eventos leídos después del último commit. Aquí antifraude ya había mostrado
  los 3 nuevos, el grupo los tenía sin confirmar (lag 3), y al volver los recibió
  otra vez. Es entrega al menos una vez.
- **V1-ter.** Si el kill -9 llega antes del primer commit, el grupo queda sin
  offsets. Al volver sin --from-beginning, el consumidor de consola usa
  `auto.offset.reset=latest` y arranca en el final, así que los 6 eventos nunca se
  procesan en ese grupo. Además, durante unos 45 s (`session.timeout.ms` por
  defecto) el consumidor muerto conserva las 3 particiones y el nuevo no recibe
  nada. Lo que se publique en ese lapso también se salta, como pasó en la primera
  corrida de V1-ter.

Para la guía del relator, la regla práctica es que Ctrl+C cierra y confirma, y
kill -9 deja todo como estaba en el último commit. ACT-05 retoma esto con el
cliente .NET.

## V2 · Ver partición y offset de cada evento

```
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group auditoria --from-beginning --property print.partition=true --property print.offset=true --max-messages 3
Option --property is deprecated and will be removed in a future version. Use --formatter-property instead.
Partition:0	Offset:0	{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
Partition:0	Offset:1	{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
Partition:0	Offset:2	{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
Processed a total of 3 messages
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --from-beginning --formatter-property print.partition=true --formatter-property print.offset=true --max-messages 3
Partition:0	Offset:0	{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
Partition:0	Offset:1	{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
Partition:0	Offset:2	{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
Processed a total of 3 messages
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --from-beginning --formatter-property print.offset=true --max-messages 3
Offset:0	{"id":"a0100000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":150000.00,"moneda":"COP","fecha":"2026-11-27T08:00:00-05:00"}
Offset:1	{"id":"a0100000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":89900.50,"moneda":"COP","fecha":"2026-11-27T08:01:00-05:00"}
Offset:2	{"id":"a0100000-0000-4000-8000-000000000003","cuenta":"CTA-1003","monto":1200000.00,"moneda":"COP","fecha":"2026-11-27T08:02:00-05:00"}
Processed a total of 3 messages
```

`--property` funciona, pero la CLI 4.2.1 avisa que está obsoleta. La forma vigente y
más corta para ver partición y offset es
`--formatter-property print.partition=true --formatter-property print.offset=true`.
Si solo interesa el offset, basta `--formatter-property print.offset=true`. No hay
una forma más corta que no use la opción obsoleta.
