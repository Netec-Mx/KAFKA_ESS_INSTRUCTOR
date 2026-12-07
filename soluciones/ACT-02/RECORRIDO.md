# ACT-02 · Recorrido verificado

Material del instructor. Cada bloque es la salida real, sin editar, de una corrida
hecha el 28 de noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1 y los
envoltorios de cli/. Los comandos se escriben desde la raíz del repo.

Cada consumidor corrió en su propia terminal. En este registro, una terminal es un
proceso aparte cuya salida se muestra entre las marcas `----- terminal` y
`----- fin terminal`. "Ctrl+C" se envió como SIGINT, que es lo que manda la
terminal al presionarlo. La línea `<<< t=... >>>` marca los segundos desde R1.
Las líneas entre paréntesis son anotaciones del registro y no salida de Kafka.

## Punto de partida

```
$ bash practicas/ACT-02-claves-particiones-grupos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Se borra el grupo liquidacion y sus offsets
[INFO] Se borra el grupo lectura-act02 y sus offsets
[INFO] Se borra el topic pagos-act02 y sus eventos
[INFO] Se borra el topic pagos-act02-sin-clave y sus eventos
[OK] ACT-02 en su punto de partida. No existen los topics pagos-act02 y pagos-act02-sin-clave ni los grupos liquidacion y lectura-act02
```

## Recorrido R1 a R9, con R5b

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act02 --partitions 3 --replication-factor 1
Created topic pagos-act02.
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-con-clave.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02
pagos-act02:0:6
pagos-act02:1:6
pagos-act02:2:3
```

### R2

```

<<< t=3 s >>>
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group lectura-act02 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 15
Partition:1	Offset:0	CTA-1001	{"id":"a0200000-0000-4000-8000-000000000001","cuenta":"CTA-1001","secuencia":1,"monto":42000.00,"moneda":"COP","fecha":"2026-11-27T09:01:00-05:00"}
Partition:1	Offset:1	CTA-1003	{"id":"a0200000-0000-4000-8000-000000000003","cuenta":"CTA-1003","secuencia":1,"monto":16000.00,"moneda":"COP","fecha":"2026-11-27T09:03:00-05:00"}
Partition:1	Offset:2	CTA-1003	{"id":"a0200000-0000-4000-8000-000000000006","cuenta":"CTA-1003","secuencia":2,"monto":27000.00,"moneda":"COP","fecha":"2026-11-27T09:06:00-05:00"}
Partition:1	Offset:3	CTA-1001	{"id":"a0200000-0000-4000-8000-000000000008","cuenta":"CTA-1001","secuencia":2,"monto":51000.00,"moneda":"COP","fecha":"2026-11-27T09:08:00-05:00"}
Partition:1	Offset:4	CTA-1001	{"id":"a0200000-0000-4000-8000-000000000014","cuenta":"CTA-1001","secuencia":3,"monto":23000.00,"moneda":"COP","fecha":"2026-11-27T09:14:00-05:00"}
Partition:1	Offset:5	CTA-1003	{"id":"a0200000-0000-4000-8000-000000000015","cuenta":"CTA-1003","secuencia":3,"monto":10000.00,"moneda":"COP","fecha":"2026-11-27T09:15:00-05:00"}
Partition:2	Offset:0	CTA-1010	{"id":"a0200000-0000-4000-8000-000000000005","cuenta":"CTA-1010","secuencia":1,"monto":40000.00,"moneda":"COP","fecha":"2026-11-27T09:05:00-05:00"}
Partition:2	Offset:1	CTA-1010	{"id":"a0200000-0000-4000-8000-000000000007","cuenta":"CTA-1010","secuencia":2,"monto":14000.00,"moneda":"COP","fecha":"2026-11-27T09:07:00-05:00"}
Partition:2	Offset:2	CTA-1010	{"id":"a0200000-0000-4000-8000-000000000013","cuenta":"CTA-1010","secuencia":3,"monto":36000.00,"moneda":"COP","fecha":"2026-11-27T09:13:00-05:00"}
Partition:0	Offset:0	CTA-1002	{"id":"a0200000-0000-4000-8000-000000000002","cuenta":"CTA-1002","secuencia":1,"monto":29000.00,"moneda":"COP","fecha":"2026-11-27T09:02:00-05:00"}
Partition:0	Offset:1	CTA-1004	{"id":"a0200000-0000-4000-8000-000000000004","cuenta":"CTA-1004","secuencia":1,"monto":53000.00,"moneda":"COP","fecha":"2026-11-27T09:04:00-05:00"}
Partition:0	Offset:2	CTA-1004	{"id":"a0200000-0000-4000-8000-000000000009","cuenta":"CTA-1004","secuencia":2,"monto":38000.00,"moneda":"COP","fecha":"2026-11-27T09:09:00-05:00"}
Partition:0	Offset:3	CTA-1002	{"id":"a0200000-0000-4000-8000-000000000010","cuenta":"CTA-1002","secuencia":2,"monto":25000.00,"moneda":"COP","fecha":"2026-11-27T09:10:00-05:00"}
Partition:0	Offset:4	CTA-1002	{"id":"a0200000-0000-4000-8000-000000000011","cuenta":"CTA-1002","secuencia":3,"monto":12000.00,"moneda":"COP","fecha":"2026-11-27T09:11:00-05:00"}
Partition:0	Offset:5	CTA-1004	{"id":"a0200000-0000-4000-8000-000000000012","cuenta":"CTA-1004","secuencia":3,"monto":49000.00,"moneda":"COP","fecha":"2026-11-27T09:12:00-05:00"}
Processed a total of 15 messages
```

### R3

```

<<< t=7 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act02-sin-clave --partitions 3 --replication-factor 1
Created topic pagos-act02-sin-clave.
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave < datos/act02-sin-clave.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave
pagos-act02-sin-clave:0:210
pagos-act02-sin-clave:1:632
pagos-act02-sin-clave:2:418
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave --group lectura-act02 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --timeout-ms 10000 2>/dev/null | sed -n 's/^Partition:\([0-9]*\).*"orden":\([0-9]*\).*/\2 \1/p' | sort -n | awk 'NR==1 || $2!=p {if (NR>1) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"; p=$2; d=$1} {h=$1} END {if (NR) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"}'
partición 1, orden 1 a 211, 211 pagos
partición 2, orden 212 a 421, 210 pagos
partición 1, orden 422 a 842, 421 pagos
partición 0, orden 843 a 1052, 210 pagos
partición 2, orden 1053 a 1260, 208 pagos
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group lectura-act02

Consumer group 'lectura-act02' has no active members.
```

### R4

```

<<< t=25 s >>>
[c1] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
(0 s hasta ver 1 miembro(s) en el grupo)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 3               -               pagos-act02:0,1,2    -               -                   
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
liquidacion     pagos-act02     0          -               6               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
liquidacion     pagos-act02     1          -               6               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
liquidacion     pagos-act02     2          -               3               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
```

### R5

```

<<< t=31 s >>>
[c2] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
(0 s hasta ver 2 miembro(s) en el grupo)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-7848a33b-244d-4375-aea7-cdef755288a1 /10.244.0.1     console-consumer 1               -               pagos-act02:2        -               -                   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 2               -               pagos-act02:0,1      -               -                   
[c3] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
[c4] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
(0 s hasta ver 4 miembro(s) en el grupo)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-7848a33b-244d-4375-aea7-cdef755288a1 /10.244.0.1     console-consumer 1               -               pagos-act02:1        -               -                   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 1               -               pagos-act02:0        -               -                   
liquidacion     console-consumer-7881398b-2532-49f8-84bb-b25d5c70e727 /10.244.0.1     console-consumer 1               -               pagos-act02:2        -               -                   
liquidacion     console-consumer-af4984ec-2609-4dbe-90d1-68ad6d9d2233 /10.244.0.1     console-consumer 0               -               -                    -               -                   
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
liquidacion     pagos-act02     1          6               6               0               console-consumer-7848a33b-244d-4375-aea7-cdef755288a1 /10.244.0.1     console-consumer
liquidacion     pagos-act02     0          6               6               0               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
liquidacion     pagos-act02     2          3               3               0               console-consumer-7881398b-2532-49f8-84bb-b25d5c70e727 /10.244.0.1     console-consumer
```

### R5b

```

<<< t=41 s >>>
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-durante-r5.txt
(líneas nuevas en cada terminal desde que se publicó)
----- terminal c1 -----
{"id":"a0200000-0000-4000-8000-000000000017","cuenta":"CTA-1002","secuencia":4,"monto":18000.00,"moneda":"COP","fecha":"2026-11-27T09:17:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000019","cuenta":"CTA-1004","secuencia":4,"monto":26000.00,"moneda":"COP","fecha":"2026-11-27T09:19:00-05:00"}
----- fin terminal c1 -----
----- terminal c2 -----
{"id":"a0200000-0000-4000-8000-000000000016","cuenta":"CTA-1001","secuencia":4,"monto":31000.00,"moneda":"COP","fecha":"2026-11-27T09:16:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000018","cuenta":"CTA-1003","secuencia":4,"monto":44000.00,"moneda":"COP","fecha":"2026-11-27T09:18:00-05:00"}
----- fin terminal c2 -----
----- terminal c3 -----
----- fin terminal c3 -----
----- terminal c4 -----
{"id":"a0200000-0000-4000-8000-000000000020","cuenta":"CTA-1010","secuencia":4,"monto":39000.00,"moneda":"COP","fecha":"2026-11-27T09:20:00-05:00"}
----- fin terminal c4 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-7848a33b-244d-4375-aea7-cdef755288a1 /10.244.0.1     console-consumer 1               -               pagos-act02:1        -               -                   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 1               -               pagos-act02:0        -               -                   
liquidacion     console-consumer-7881398b-2532-49f8-84bb-b25d5c70e727 /10.244.0.1     console-consumer 1               -               pagos-act02:2        -               -                   
liquidacion     console-consumer-af4984ec-2609-4dbe-90d1-68ad6d9d2233 /10.244.0.1     console-consumer 0               -               -                    -               -                   
```

### R6

```

<<< t=44 s >>>
[c1] Ctrl+C
[c2] Ctrl+C
[c3] Ctrl+C
[c4] Ctrl+C
----- terminal c1 -----
{"id":"a0200000-0000-4000-8000-000000000001","cuenta":"CTA-1001","secuencia":1,"monto":42000.00,"moneda":"COP","fecha":"2026-11-27T09:01:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000003","cuenta":"CTA-1003","secuencia":1,"monto":16000.00,"moneda":"COP","fecha":"2026-11-27T09:03:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000006","cuenta":"CTA-1003","secuencia":2,"monto":27000.00,"moneda":"COP","fecha":"2026-11-27T09:06:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000008","cuenta":"CTA-1001","secuencia":2,"monto":51000.00,"moneda":"COP","fecha":"2026-11-27T09:08:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000014","cuenta":"CTA-1001","secuencia":3,"monto":23000.00,"moneda":"COP","fecha":"2026-11-27T09:14:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000015","cuenta":"CTA-1003","secuencia":3,"monto":10000.00,"moneda":"COP","fecha":"2026-11-27T09:15:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000005","cuenta":"CTA-1010","secuencia":1,"monto":40000.00,"moneda":"COP","fecha":"2026-11-27T09:05:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000007","cuenta":"CTA-1010","secuencia":2,"monto":14000.00,"moneda":"COP","fecha":"2026-11-27T09:07:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000013","cuenta":"CTA-1010","secuencia":3,"monto":36000.00,"moneda":"COP","fecha":"2026-11-27T09:13:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000002","cuenta":"CTA-1002","secuencia":1,"monto":29000.00,"moneda":"COP","fecha":"2026-11-27T09:02:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000004","cuenta":"CTA-1004","secuencia":1,"monto":53000.00,"moneda":"COP","fecha":"2026-11-27T09:04:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000009","cuenta":"CTA-1004","secuencia":2,"monto":38000.00,"moneda":"COP","fecha":"2026-11-27T09:09:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000010","cuenta":"CTA-1002","secuencia":2,"monto":25000.00,"moneda":"COP","fecha":"2026-11-27T09:10:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000011","cuenta":"CTA-1002","secuencia":3,"monto":12000.00,"moneda":"COP","fecha":"2026-11-27T09:11:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000012","cuenta":"CTA-1004","secuencia":3,"monto":49000.00,"moneda":"COP","fecha":"2026-11-27T09:12:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000017","cuenta":"CTA-1002","secuencia":4,"monto":18000.00,"moneda":"COP","fecha":"2026-11-27T09:17:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000019","cuenta":"CTA-1004","secuencia":4,"monto":26000.00,"moneda":"COP","fecha":"2026-11-27T09:19:00-05:00"}
Processed a total of 17 messages
----- fin terminal c1 -----
----- terminal c2 -----
{"id":"a0200000-0000-4000-8000-000000000016","cuenta":"CTA-1001","secuencia":4,"monto":31000.00,"moneda":"COP","fecha":"2026-11-27T09:16:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000018","cuenta":"CTA-1003","secuencia":4,"monto":44000.00,"moneda":"COP","fecha":"2026-11-27T09:18:00-05:00"}
Processed a total of 2 messages
----- fin terminal c2 -----
----- terminal c3 -----
Processed a total of 0 messages
----- fin terminal c3 -----
----- terminal c4 -----
{"id":"a0200000-0000-4000-8000-000000000020","cuenta":"CTA-1010","secuencia":4,"monto":39000.00,"moneda":"COP","fecha":"2026-11-27T09:20:00-05:00"}
Processed a total of 1 messages
----- fin terminal c4 -----
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-con-clave-tarde.txt
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

Consumer group 'liquidacion' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion     pagos-act02     0          8               10              2               -               -               -
liquidacion     pagos-act02     1          8               12              4               -               -               -
liquidacion     pagos-act02     2          4               5               1               -               -               -
```

### R7

```

<<< t=48 s >>>
[c5] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
(0 s hasta ver 1 miembro(s) en el grupo)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --execute

Error: Assignments can only be reset if the group 'liquidacion' is inactive, but the current state is Stable.

GROUP           TOPIC           PARTITION  NEW-OFFSET
(código de salida 0)
(c5 leyó 7 pagos, 0 s después del intento de reposicionar)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
liquidacion     pagos-act02     0          8               10              2               console-consumer-f7cfc61c-9887-4b06-96a9-7823fc6e4659 /10.244.0.1     console-consumer
liquidacion     pagos-act02     1          8               12              4               console-consumer-f7cfc61c-9887-4b06-96a9-7823fc6e4659 /10.244.0.1     console-consumer
liquidacion     pagos-act02     2          4               5               1               console-consumer-f7cfc61c-9887-4b06-96a9-7823fc6e4659 /10.244.0.1     console-consumer
```

### R8

```

<<< t=53 s >>>
[c5] Ctrl+C
----- terminal c5 -----
{"id":"a0200000-0000-4000-8000-000000000022","cuenta":"CTA-1001","secuencia":5,"monto":34000.00,"moneda":"COP","fecha":"2026-11-27T09:22:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000024","cuenta":"CTA-1003","secuencia":5,"monto":8000.00,"moneda":"COP","fecha":"2026-11-27T09:24:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000025","cuenta":"CTA-1001","secuencia":6,"monto":45000.00,"moneda":"COP","fecha":"2026-11-27T09:25:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000027","cuenta":"CTA-1001","secuencia":7,"monto":19000.00,"moneda":"COP","fecha":"2026-11-27T09:27:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000023","cuenta":"CTA-1010","secuencia":5,"monto":21000.00,"moneda":"COP","fecha":"2026-11-27T09:23:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000021","cuenta":"CTA-1004","secuencia":5,"monto":47000.00,"moneda":"COP","fecha":"2026-11-27T09:21:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000026","cuenta":"CTA-1002","secuencia":5,"monto":32000.00,"moneda":"COP","fecha":"2026-11-27T09:26:00-05:00"}
Processed a total of 7 messages
----- fin terminal c5 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --dry-run

GROUP           TOPIC           PARTITION  NEW-OFFSET
liquidacion     pagos-act02     1          0
liquidacion     pagos-act02     2          0
liquidacion     pagos-act02     0          0
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

Consumer group 'liquidacion' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion     pagos-act02     0          10              10              0               -               -               -
liquidacion     pagos-act02     1          12              12              0               -               -               -
liquidacion     pagos-act02     2          5               5               0               -               -               -
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --execute

GROUP           TOPIC           PARTITION  NEW-OFFSET
liquidacion     pagos-act02     1          0
liquidacion     pagos-act02     2          0
liquidacion     pagos-act02     0          0
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

Consumer group 'liquidacion' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion     pagos-act02     0          0               10              10              -               -               -
liquidacion     pagos-act02     1          0               12              12              -               -               -
liquidacion     pagos-act02     2          0               5               5               -               -               -
```

### R9

```

<<< t=57 s >>>
[c6] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
[c6] Ctrl+C
----- terminal c6 -----
{"id":"a0200000-0000-4000-8000-000000000001","cuenta":"CTA-1001","secuencia":1,"monto":42000.00,"moneda":"COP","fecha":"2026-11-27T09:01:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000003","cuenta":"CTA-1003","secuencia":1,"monto":16000.00,"moneda":"COP","fecha":"2026-11-27T09:03:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000006","cuenta":"CTA-1003","secuencia":2,"monto":27000.00,"moneda":"COP","fecha":"2026-11-27T09:06:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000008","cuenta":"CTA-1001","secuencia":2,"monto":51000.00,"moneda":"COP","fecha":"2026-11-27T09:08:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000014","cuenta":"CTA-1001","secuencia":3,"monto":23000.00,"moneda":"COP","fecha":"2026-11-27T09:14:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000015","cuenta":"CTA-1003","secuencia":3,"monto":10000.00,"moneda":"COP","fecha":"2026-11-27T09:15:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000016","cuenta":"CTA-1001","secuencia":4,"monto":31000.00,"moneda":"COP","fecha":"2026-11-27T09:16:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000018","cuenta":"CTA-1003","secuencia":4,"monto":44000.00,"moneda":"COP","fecha":"2026-11-27T09:18:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000022","cuenta":"CTA-1001","secuencia":5,"monto":34000.00,"moneda":"COP","fecha":"2026-11-27T09:22:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000024","cuenta":"CTA-1003","secuencia":5,"monto":8000.00,"moneda":"COP","fecha":"2026-11-27T09:24:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000025","cuenta":"CTA-1001","secuencia":6,"monto":45000.00,"moneda":"COP","fecha":"2026-11-27T09:25:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000027","cuenta":"CTA-1001","secuencia":7,"monto":19000.00,"moneda":"COP","fecha":"2026-11-27T09:27:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000005","cuenta":"CTA-1010","secuencia":1,"monto":40000.00,"moneda":"COP","fecha":"2026-11-27T09:05:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000007","cuenta":"CTA-1010","secuencia":2,"monto":14000.00,"moneda":"COP","fecha":"2026-11-27T09:07:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000013","cuenta":"CTA-1010","secuencia":3,"monto":36000.00,"moneda":"COP","fecha":"2026-11-27T09:13:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000020","cuenta":"CTA-1010","secuencia":4,"monto":39000.00,"moneda":"COP","fecha":"2026-11-27T09:20:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000023","cuenta":"CTA-1010","secuencia":5,"monto":21000.00,"moneda":"COP","fecha":"2026-11-27T09:23:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000002","cuenta":"CTA-1002","secuencia":1,"monto":29000.00,"moneda":"COP","fecha":"2026-11-27T09:02:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000004","cuenta":"CTA-1004","secuencia":1,"monto":53000.00,"moneda":"COP","fecha":"2026-11-27T09:04:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000009","cuenta":"CTA-1004","secuencia":2,"monto":38000.00,"moneda":"COP","fecha":"2026-11-27T09:09:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000010","cuenta":"CTA-1002","secuencia":2,"monto":25000.00,"moneda":"COP","fecha":"2026-11-27T09:10:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000011","cuenta":"CTA-1002","secuencia":3,"monto":12000.00,"moneda":"COP","fecha":"2026-11-27T09:11:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000012","cuenta":"CTA-1004","secuencia":3,"monto":49000.00,"moneda":"COP","fecha":"2026-11-27T09:12:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000017","cuenta":"CTA-1002","secuencia":4,"monto":18000.00,"moneda":"COP","fecha":"2026-11-27T09:17:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000019","cuenta":"CTA-1004","secuencia":4,"monto":26000.00,"moneda":"COP","fecha":"2026-11-27T09:19:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000021","cuenta":"CTA-1004","secuencia":5,"monto":47000.00,"moneda":"COP","fecha":"2026-11-27T09:21:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000026","cuenta":"CTA-1002","secuencia":5,"monto":32000.00,"moneda":"COP","fecha":"2026-11-27T09:26:00-05:00"}
Processed a total of 27 messages
----- fin terminal c6 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

Consumer group 'liquidacion' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion     pagos-act02     0          10              10              0               -               -               -
liquidacion     pagos-act02     1          12              12              0               -               -               -
liquidacion     pagos-act02     2          5               5               0               -               -               -
```

## Tiempo

R1 a R9 tomó 69 s, dirigido por script y con esperas de pocos segundos entre pasos.
Un alumno que escribe cada comando y lee cada salida tardará bastante más. Ese
tiempo no está medido.

## Estado final

```
$ bash practicas/ACT-02-claves-particiones-grupos/verificar.sh
[OK] El topic pagos-act02 tiene 3 particiones
[OK] El topic pagos-act02 tiene los 15 pagos de act02-con-clave.txt, los 5 de act02-durante-r5.txt y los 7 de act02-con-clave-tarde.txt
[OK] CTA-1001 tiene sus 7 pagos en una sola partición y en orden (1,2,3,4,5,6,7)
[OK] CTA-1002 tiene sus 5 pagos en una sola partición y en orden (1,2,3,4,5)
[OK] CTA-1003 tiene sus 5 pagos en una sola partición y en orden (1,2,3,4,5)
[OK] CTA-1004 tiene sus 5 pagos en una sola partición y en orden (1,2,3,4,5)
[OK] CTA-1010 tiene sus 5 pagos en una sola partición y en orden (1,2,3,4,5)
[OK] El topic pagos-act02-sin-clave tiene los 1260 pagos repartidos en 3 particiones (p0=210 p1=632 p2=418)
[OK] El grupo liquidacion confirmó los 27 pagos (lag 0)

[OK] ACT-02 completa
exit=0
```

## Notas para la guía del instructor

Lo que sigue sale de esta corrida y de las corridas de probar.sh del 27 y 28 de noviembre de 2026
en la Mac.

### Claves

- Con 3 particiones, CTA-1001 y CTA-1003 caen en la partición 1, CTA-1002 y
  CTA-1004 en la 0 y CTA-1010 en la 2. Las cuentas CTA-1005 a CTA-1009 no caen en
  la 2. Por eso la quinta cuenta es CTA-1010.
- El orden se cumple dentro de cada cuenta y no entre cuentas. En R2 el consumidor
  entrega la partición 1, después la 2 y después la 0.

### Lecturas con lectura-act02

- R2 y R3 leen con `--group lectura-act02` y `--command-property enable.auto.commit=false`.
  El grupo no confirma offsets, así que la lectura se puede repetir y siempre trae
  todo. El describe de R3 lo muestra sin miembros y sin offsets. preparar.sh lo borra.
- Sin `--group`, cada lectura deja un grupo `console-consumer-NNNNN`.

### Sin clave

- El productor de consola 4.2.1 usa por defecto batch.size 16384 y linger.ms 1000.
  Con este archivo cambia de partición cada 211 líneas, más o menos.
- En cada corte elige la partición siguiente al azar y puede repetir la misma.
  En esta corrida la partición 1 recibió dos lotes seguidos, 421 pagos del 422 al 842.
- Los tramos se cuentan con la línea de R3. Usa solo sed, sort y awk, que vienen
  con Git Bash. En el Windows de pruebas tarda 15 o 25 s y en la Mac 14, casi todo de la
  CLI, que espera 10 s a que no lleguen más pagos. sed, sort y awk tardan 0,1 s.

### Grupo

- En R4 el grupo aún no muestra offsets (CURRENT-OFFSET "-") aunque c1 ya leyó
  los 15. La confirmación automática llega a los 5 s. En R5 ya aparecen.
- c1 lee los 15 pagos en R4, antes de que lleguen los demás. En R5 cada uno de los
  tres consumidores con partición tiene pagos, pero no hay pagos nuevos que leer.
- R5b publica act02-durante-r5.txt, un pago por cuenta, con los cuatro conectados.
  En esta corrida c1 imprimió los de la partición 0, c2 los de la 1 y c4 el de la 2.
- Con cuatro consumidores uno queda con 0 particiones y en R5b no imprime nada.
  No siempre es el último en arrancar. En esta corrida fue c3. Se ve en el describe.
- El grupo usa el protocolo classic con la estrategia range, según --describe --state.
  Por eso las columnas de época muestran "-".

### Reposicionar

- En R7 la CLI informa el error pero termina con código de salida 0. Un script no
  puede confiar en el código. Debe leer el texto o comprobar los offsets después.
- El estado que nombra el error depende del momento. En esta corrida fue
  Stable. En otras fue PreparingRebalance, porque c5 acababa de unirse.
- En R7 el describe muestra 8, 8 y 4 confirmados aunque c5 ya leyó los 7 nuevos.
  Es otra vez la confirmación automática cada 5 s. Al detenerlo con Ctrl+C
  confirma, y R8 ya muestra 10, 12 y 5.
- R8 usa `--dry-run` y después `--execute`. Ninguno de los dos muestra avisos.
  Sin ninguna de las dos opciones, la 4.2.1 avisa que la 5.0 exigirá una.
- El primer consumidor de un grupo nuevo necesita --from-beginning. Sin esa opción
  empieza por el final y confirma todo sin haber leído nada.
