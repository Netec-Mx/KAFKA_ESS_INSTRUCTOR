# ACT-02 Guía del relator, Comprobar el efecto de claves, particiones y grupos de consumidores

## Resumen

Al terminar, el alumno sabe que la clave decide la partición y que el orden se cumple dentro de cada cuenta, no en el topic completo. Ve que sin clave el productor llena lotes y los manda a una partición antes de cambiar a otra, y que el reparto cambia de una corrida a otra. Comprueba que un grupo reparte particiones entre sus consumidores y que el que sobra queda sin trabajo. Mide el lag, ve que reposicionar exige el grupo detenido, reprocesa todo y calcula el throughput pico que usará en ACT-04.

## Antes de la clase

Comprueba que el laboratorio esté arriba y ejecuta `preparar.sh` una vez para ver que llega a la línea `[OK] ACT-02 en su punto de partida`. El script borra solo los topics `pagos-act02` y `pagos-act02-sin-clave` y los grupos `liquidacion` y `lectura-act02`, y se detiene si algún grupo tiene consumidores conectados. Cuánto tarda `preparar.sh` no está medido.

El RECORRIDO hizo los pasos con clave y de grupos en 69 s, dirigido por script. El tiempo de un alumno que escribe y lee cada salida no está medido. La práctica dura 67 minutos y usa cinco ventanas de Git Bash. Pide que las tengan abiertas en la carpeta raíz del repositorio antes de empezar.

Ten a mano `datos/act02-trafico.txt` para el paso 11. Dice 4500 pagos por segundo en hora pico y 850 bytes de tamaño medio.

## Paso a paso

En el RECORRIDO las terminales se llaman c1 a c6. En la guía del alumno c1 es la Ventana 2, c2 la Ventana 3, c3 la Ventana 4 y c4 la Ventana 5. c5 y c6 son los consumidores de los pasos 8 y 10, ambos en la Ventana 2.

### Antes de empezar

**Predicción correcta.** Si es la primera vez, no hay nada que borrar y solo aparecen la primera y la última línea. Si ya se corrió antes, aparece una línea `[INFO]` por cada grupo y topic que borra.

**Salida real.**

```
$ bash practicas/ACT-02-claves-particiones-grupos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Se borra el grupo liquidacion y sus offsets
[INFO] Se borra el grupo lectura-act02 y sus offsets
[INFO] Se borra el topic pagos-act02 y sus eventos
[INFO] Se borra el topic pagos-act02-sin-clave y sus eventos
[OK] ACT-02 en su punto de partida. No existen los topics pagos-act02 y pagos-act02-sin-clave ni los grupos liquidacion y lectura-act02
```

**Qué preguntar al grupo.**
- ¿Por qué el script se niega a borrar un grupo que tiene consumidores conectados?
- ¿Qué se pierde al borrar un grupo, los eventos o la posición de lectura?

### Paso 1. Crear el topic y publicar con clave

**Predicción correcta.** Cada cuenta tiene 3 pagos en `datos/act02-con-clave.txt`. CTA-1002 y CTA-1004 caen en la partición 0, CTA-1001 y CTA-1003 en la 1 y CTA-1010 en la 2. Por eso quedan 6, 6 y 3 eventos. Nadie puede adivinar la partición exacta de una cuenta. Lo que sí se puede predecir es que todos los pagos de una cuenta caen juntos. Este reparto se repite igual en cada corrida, porque depende solo de la clave y del número de particiones.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act02 --partitions 3 --replication-factor 1
Created topic pagos-act02.
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-con-clave.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02
pagos-act02:0:6
pagos-act02:1:6
pagos-act02:2:3
```

**Qué preguntar al grupo.**
- ¿Por qué la partición 2 tiene la mitad de eventos que las otras?
- ¿Qué pasaría con esas cuentas si el topic tuviera cuatro particiones?
- Las cuentas CTA-1005 a CTA-1009 no caen en la partición 2. ¿Por qué crees que la quinta cuenta del archivo es CTA-1010?

### Paso 2. Ver la partición y el orden de cada cuenta

**Predicción correcta.** Las líneas no salen en el orden del archivo. El consumidor entrega partición por partición, en esta corrida la 1, después la 2 y después la 0. Dentro de cada cuenta el campo `secuencia` avanza 1, 2, 3. El orden se cumple por cuenta y no entre cuentas. La partición de cada cuenta y el orden de sus secuencias no cambian entre corridas.

**Salida real.**

```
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

**Qué preguntar al grupo.**
- El id 000000000002 salió casi al final. ¿Kafka desordenó los pagos?
- ¿Qué orden necesita una aplicación que lleva el saldo de cada cuenta, el del topic completo o el de cada cuenta?
- El grupo `lectura-act02` no confirma su posición. ¿Qué pasa si repites esta lectura?

### Paso 3. Publicar sin clave un volumen mayor

**Predicción correcta.** El archivo tiene 1260 pagos. No se reparten uno a uno. El productor de consola junta los pagos en lotes y manda cada lote a una partición. Con este archivo cambia de partición cada 211 líneas, más o menos. En cada cambio elige la siguiente partición al azar y puede repetir la misma. En esta corrida la partición 1 recibió dos lotes seguidos, 421 pagos del 422 al 842. El describe de `lectura-act02` sale sin miembros y sin offsets, porque ese grupo no confirma nada.

El reparto cambia de una corrida a otra. Lo que debe coincidir es que los pagos llegan en tramos de unos 210 y que el total es 1260. Los valores por partición y el orden de los tramos no coinciden. El comando de los tramos tarda unos 14 s en Mac y de 15 a 25 s en Windows, casi todo por la espera de 10 s de la CLI.

**Salida real.**

```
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

**Qué preguntar al grupo.**
- ¿Por qué la partición 1 tiene el triple de pagos que la 0, si nadie eligió partición?
- ¿Puede una misma partición recibir dos tramos seguidos? ¿Dónde lo ves?
- ¿Qué pasaría con el orden de los pagos de una cuenta si se publicaran sin clave?

### Paso 4. Un consumidor en el grupo liquidacion

**Predicción correcta.** Un consumidor solo recibe las tres particiones. Imprime los 15 pagos y se queda esperando. Justo al arrancar el describe puede mostrar CURRENT-OFFSET y LAG como `-` aunque ya leyó todo, porque la confirmación automática llega a los 5 s. Si repiten el describe después de unos segundos, aparecen 6, 6 y 3 con lag 0. El CONSUMER-ID cambia en cada corrida.

**Salida real.**

```
[c1] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 3               -               pagos-act02:0,1,2    -               -                   
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
liquidacion     pagos-act02     0          -               6               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
liquidacion     pagos-act02     1          -               6               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
liquidacion     pagos-act02     2          -               3               -               console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer
```

**Qué preguntar al grupo.**
- ¿Por qué el consumidor ya leyó los 15 pagos pero el grupo muestra `-`?
- ¿Qué guarda el grupo, los pagos o la posición en cada partición?

### Paso 5. Dos y después cuatro consumidores

**Predicción correcta.** Con dos consumidores uno queda con dos particiones y el otro con una. Con cuatro, tres consumidores tienen una partición cada uno y el cuarto queda con 0. Los nuevos no imprimen nada al arrancar aunque usen `--from-beginning`, porque el grupo ya confirmó 6, 6 y 3. Esa opción solo aplica cuando el grupo no tiene offsets.

Qué consumidor recibe cada partición cambia de una corrida a otra. Lo que debe coincidir es el conteo, 2 y 1 con dos consumidores, y 1, 1, 1 y 0 con cuatro. En esta corrida el que quedó con 0 fue c3, la Ventana 4, y no el último en arrancar.

**Salida real.**

```
[c2] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose

GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion     console-consumer-7848a33b-244d-4375-aea7-cdef755288a1 /10.244.0.1     console-consumer 1               -               pagos-act02:2        -               -                   
liquidacion     console-consumer-4e3a3c90-9271-4de2-920c-0134f6fae637 /10.244.0.1     console-consumer 2               -               pagos-act02:0,1      -               -                   
[c3] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
[c4] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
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

**Qué preguntar al grupo.**
- ¿Por qué los consumidores nuevos no leen desde el principio si llevan `--from-beginning`?
- ¿Cuántas particiones haría falta para que los cuatro trabajen?
- ¿Sirve de algo el cuarto consumidor si nunca recibe partición?

### Paso 6. Publicar con los cuatro consumidores conectados

**Predicción correcta.** Se publica un pago por cuenta. Cada pago aparece en la ventana del consumidor que tiene la partición de esa cuenta. Los pagos de CTA-1002 y CTA-1004 van al de la partición 0, los de CTA-1001 y CTA-1003 al de la 1 y el de CTA-1010 al de la 2. Una ventana no muestra nada.

Qué ventana muestra cada cuenta cambia de una corrida a otra, porque depende del reparto del paso 5. En esta corrida c1 (Ventana 2) mostró CTA-1002 y CTA-1004, c2 (Ventana 3) CTA-1001 y CTA-1003, c4 (Ventana 5) CTA-1010 y c3 (Ventana 4) nada. Lo que debe coincidir es que las cuentas de una misma partición salen juntas en una sola ventana y que la ventana callada es la del consumidor con `#PARTITIONS` en 0.

**Salida real.**

```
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

**Qué preguntar al grupo.**
- ¿Cómo relacionas el CONSUMER-ID con 0 particiones con una de tus ventanas?
- ¿Por qué CTA-1001 y CTA-1003 salieron en la misma ventana?
- Si cierras la ventana que sí recibe CTA-1010, ¿quién recibe los siguientes pagos de esa cuenta?

### Paso 7. Detener el grupo y medir el lag

**Predicción correcta.** Al presionar Ctrl+C cada consumidor imprime cuántos pagos leyó y confirma su posición. El grupo queda en 8, 8 y 4. El archivo tarde trae 7 pagos, 4 de la partición 1 (tres de CTA-1001 y uno de CTA-1003), 2 de la partición 0 y 1 de la partición 2. Por eso el lag queda en 2, 4 y 1.

Los números de `Processed a total of` cambian de una corrida a otra, según qué ventana tuvo qué partición. Lo que debe coincidir es que suman 20, los 15 del paso 1 y los 5 del paso 6. La tabla de lag no cambia.

**Salida real.**

```
[c1] Ctrl+C
[c2] Ctrl+C
[c3] Ctrl+C
[c4] Ctrl+C
----- terminal c1 -----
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

**Qué preguntar al grupo.**
- ¿Por qué la Ventana 2 leyó 17 pagos y otra leyó 0?
- ¿Qué significa un lag de 4 en la partición 1, en pagos concretos?
- ¿Los 7 pagos nuevos se perdieron porque nadie estaba escuchando?

### Paso 8. Intentar reposicionar con un consumidor conectado

**Predicción correcta.** El consumidor no lleva `--from-beginning` y el grupo tiene offsets, así que retoma donde quedó y lee los 7 pagos pendientes. El reposicionamiento no se aplica. La CLI imprime un error que dice que el grupo debe estar inactivo y una tabla vacía, pero el comando termina con código 0. Por eso hay que leer la salida.

El estado que nombra el error cambia de una corrida a otra. En esta corrida fue Stable y en otras fue PreparingRebalance, porque el consumidor acababa de unirse. En el RECORRIDO el reposicionamiento se intentó en el mismo segundo en que el consumidor entró al grupo, y el describe todavía muestra 8, 8 y 4 aunque ya leyó los 7 pagos. La guía del alumno pide esperar unos diez segundos antes de reposicionar. Con esa espera ya pasó la confirmación automática de 5 s. En una corrida que siguió la guía del alumno, con la espera, el error nombró el estado Stable y el describe mostró 10, 12 y 5 con lag 0. Las dos cosas son correctas. Lo que debe coincidir es que CURRENT-OFFSET no volvió a 0.

**Salida real.**

```
[c5] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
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

**Qué preguntar al grupo.**
- El comando no mostró nada en rojo y terminó bien. ¿Se reposicionó el grupo?
- ¿Por qué Kafka no deja mover la posición de un grupo con consumidores conectados?
- ¿Cómo comprobaría un script que el reposicionamiento funcionó?

### Paso 9. Reposicionar con el grupo detenido

**Predicción correcta.** Al detener el consumidor confirma lo que leyó y el grupo queda en 10, 12 y 5 con lag 0. `--dry-run` muestra NEW-OFFSET en 0 para las tres particiones y no cambia nada, el describe sigue en 10, 12 y 5. Con `--execute` el grupo queda en 0 y el lag pasa a 10, 12 y 5.

**Salida real.**

```
[c5] Ctrl+C
----- terminal c5 -----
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

**Qué preguntar al grupo.**
- ¿Para qué sirve `--dry-run` si no cambia nada?
- ¿Qué se borró al reposicionar, los pagos o la posición del grupo?
- ¿Qué crees que leerá el próximo consumidor del grupo?

### Paso 10. Reprocesar

**Predicción correcta.** El consumidor no lleva `--from-beginning`, pero el grupo tiene offsets en 0, así que empieza desde el principio. Lee 27 pagos, los 15 del paso 1, los 5 del paso 6 y los 7 del paso 7. Al detenerlo el grupo queda en 10, 12 y 5 con lag 0. Los pagos salen agrupados por partición y, dentro de cada cuenta, en orden de secuencia. En esta corrida salieron la partición 1, la 2 y la 0, igual que en el paso 2.

**Salida real.**

```
[c6] $ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
[c6] Ctrl+C
----- terminal c6 -----
{"id":"a0200000-0000-4000-8000-000000000001","cuenta":"CTA-1001","secuencia":1,"monto":42000.00,"moneda":"COP","fecha":"2026-11-27T09:01:00-05:00"}
{"id":"a0200000-0000-4000-8000-000000000003","cuenta":"CTA-1003","secuencia":1,"monto":16000.00,"moneda":"COP","fecha":"2026-11-27T09:03:00-05:00"}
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

**Qué preguntar al grupo.**
- ¿Por qué leyó desde el principio si no pusiste `--from-beginning`?
- Si este consumidor hiciera pagos de verdad, ¿qué pasaría con los 20 que ya se habían procesado?
- ¿En qué caso real conviene reposicionar un grupo?

### Paso 11. Calcular el throughput pico

**Predicción correcta.** El throughput pico en mensajes por segundo es el dato de entrada, 4500 pagos por segundo. En bytes por segundo se multiplica 4500 por 850 y da 3.825.000 bytes por segundo. Si se toma un MB como 1.000.000 de bytes, son 3,825 MB por segundo. Si se toma como 1.048.576 bytes, son unos 3,65 MB por segundo. Las dos respuestas son correctas mientras el alumno diga qué valor usó. Este resultado se usa en ACT-04.

**Salida real.** Este paso no tiene salida en el RECORRIDO. Es un cálculo sobre `datos/act02-trafico.txt`.

**Qué preguntar al grupo.**
- ¿Por qué dos compañeros pueden tener resultados distintos y estar bien los dos?
- ¿Este throughput incluye las claves y los encabezados de cada evento?
- ¿Qué otro dato hace falta para saber cuántas particiones necesita el topic?

## Errores típicos

**El consumidor del paso 4 no imprime nada.**
Síntoma. La Ventana 2 se queda esperando y el grupo muestra los offsets al final sin haber leído.
Causa. Le faltó `--from-beginning`. Un grupo nuevo sin esa opción empieza por el final y confirma todo sin leer nada.
Solución. Detén los consumidores, ejecuta `preparar.sh` y repite desde el paso 1.

```
bash practicas/ACT-02-claves-particiones-grupos/preparar.sh
```

**El alumno cree que `--from-beginning` no funciona en el paso 5.**
Síntoma. Los consumidores nuevos no imprimen nada al arrancar.
Causa. Es lo esperado. `--from-beginning` no aplica si el grupo ya tiene offsets confirmados.
Solución. Ninguna. Úsalo para explicar la diferencia entre la opción y la posición guardada del grupo.

**Un consumidor sin `--group`.**
Síntoma. El consumidor no aparece en el describe de `liquidacion` y en el paso 10 no retoma ni reprocesa lo esperado.
Causa. Sin `--group` la CLI crea un grupo propio `console-consumer-NNNNN` que no confirma en `liquidacion`.
Solución. Detenlo con Ctrl+C y vuelve a lanzar el comando de la guía copiado completo, con `--group liquidacion`.

**El reposicionamiento del paso 8 parece haber funcionado.**
Síntoma. El comando termina sin queja en la terminal y el alumno sigue.
Causa. Con un consumidor conectado Kafka rechaza el cambio, pero la CLI sale con código 0. El error está en el texto.
Solución. Leer la línea `Error: Assignments can only be reset if the group 'liquidacion' is inactive` y comprobar en el describe que CURRENT-OFFSET no volvió a 0.

**El reposicionamiento del paso 9 tampoco funciona.**
Síntoma. Sale el mismo error del paso 8 aunque la Ventana 2 ya no está.
Causa. Algún consumidor del grupo sigue vivo en otra ventana, o se cerró la ventana sin Ctrl+C. Un consumidor que muere de golpe sigue en el grupo hasta que vence `session.timeout.ms`, 45 s por defecto.
Solución. Detener con Ctrl+C todo consumidor abierto, esperar ese tiempo si se cerró una ventana, revisar con el describe que diga `has no active members` y repetir.

**`preparar.sh` dice que un grupo tiene consumidores conectados.**
Síntoma. Sale `[ERROR] El grupo liquidacion tiene ... consumidor(es) conectado(s)`.
Causa. Quedó una ventana con un consumidor abierto, o uno se cerró de golpe y aún no vence su sesión.
Solución. Ctrl+C en cada ventana, esperar unos segundos y repetir `preparar.sh`.

**El productor se queda pegado un minuto.**
Síntoma. Tras escribir mal el nombre del topic, la CLI no responde y al cabo de unos 60 s da un error.
Causa. El laboratorio no crea topics solos. Un topic que no existe no se crea y la CLI tarda 60 s en decirlo.
Solución. Corregir el nombre copiándolo desde la guía. Si se publicó en un topic equivocado no pasa nada, porque no existe.

**Los pagos sin clave cayeron en una sola partición.**
Síntoma. `kafka-get-offsets.sh` del paso 3 muestra todo en una partición y `verificar.sh` lo marca con `[ERROR]`.
Causa. Es azar. El productor elige la partición de cada lote al azar y con este archivo todo cae en una sola unas 4 de cada 1000 veces.
Solución. Seguir la `Pista` de `verificar.sh`, que borra solo `pagos-act02-sin-clave` y lo publica de nuevo, o ejecutar `preparar.sh` y repetir la práctica.

**Un archivo se publicó dos veces.**
Síntoma. Los offsets del paso 1 o el lag del paso 7 no coinciden con la tabla, y `verificar.sh` dice que se publicó algún archivo más de una vez.
Causa. Se repitió el comando del productor.
Solución. Ejecutar `preparar.sh` y empezar de nuevo, para que los pagos queden en orden.

**Un script de Apache usado directamente falla.**
Síntoma. El comando falla al arrancar cuando el alumno llama un script de `tools/` en vez del envoltorio de `cli/`.
Causa. Los scripts de Apache fallan si la ruta tiene espacios.
Solución. Usar siempre los comandos `cli/...` de la guía, desde la carpeta raíz del repositorio.

**Se usa `--property` en vez de las opciones de la guía.**
Síntoma. El alumno escribió `--property` de memoria o desde un ejemplo de internet y el comando no coincide con el de la guía.
Causa. En la CLI 4.2.1 `--property` está obsoleto.
Solución. Copiar el comando de la guía, que usa `--reader-property` en el productor y `--formatter-property` en el consumidor. Si ya publicó sin clave en `pagos-act02`, ejecutar `preparar.sh` y repetir.

**Ctrl+C en Git Bash.**
Síntoma. Al presionar Ctrl+C no aparece la línea `Processed a total of ... messages`.
Causa. La ventana se cerró o el proceso murió de golpe en vez de cerrarse con Ctrl+C. En la ventana de Git Bash del escritorio en Windows, Ctrl+C cierra en orden al consumidor de consola y este imprime esa línea. Se probó el 30 de noviembre de 2026.
Solución. Si falta la línea, anotar el conteo a partir de lo que imprimió la ventana, esperar unos 45 s antes de reposicionar y comprobar con el describe que el grupo no tiene miembros activos.

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Eventos en cada partición | | 6, 6 y 3 en las particiones 0, 1 y 2 |
| 2. Orden de las líneas y orden por cuenta | | Las líneas salen por partición y no en el orden del archivo. Cada cuenta sale en orden de secuencia |
| 3. Reparto de los pagos sin clave | | Tramos de unos 210 pagos por partición, con 1260 en total. Los valores por partición varían por corrida |
| 4. Particiones de un consumidor solo | | Las 3 particiones |
| 5. Reparto con dos y con cuatro consumidores | | Con dos, 2 y 1. Con cuatro, 1, 1, 1 y 0 |
| 6. Ventana que no muestra pagos | | La del consumidor con 0 particiones. Varía por corrida |
| 7. Lag de cada partición | | 2, 4 y 1 en las particiones 0, 1 y 2 |
| 8. Lo que lee el consumidor y si el reposicionamiento funciona | | Lee los 7 pagos pendientes. El reposicionamiento se rechaza porque el grupo está activo |
| 9. Posición y lag después de reposicionar | | Posición 0 en las tres particiones y lag 10, 12 y 5 |
| 10. Pagos leídos al reprocesar | | 27 pagos |
| 11. MB por segundo a ojo | | 3,825 MB/s con 1.000.000 de bytes por MB, o unos 3,65 MB/s con 1.048.576 |

**Cuentas y particiones, pasos 1 y 2**

| Cuenta | Partición que predije | Partición observada | Secuencias en orden |
|---|---|---|---|
| CTA-1001 | | 1 | Sí, 1, 2, 3 |
| CTA-1002 | | 0 | Sí, 1, 2, 3 |
| CTA-1003 | | 1 | Sí, 1, 2, 3 |
| CTA-1004 | | 0 | Sí, 1, 2, 3 |
| CTA-1010 | | 2 | Sí, 1, 2, 3 |

**Tramos sin clave, paso 3**

Estos son los de la corrida del RECORRIDO. Los del alumno serán otros. Debe coincidir que cada tramo ronda los 210 pagos, que un tramo puede tener el doble si la misma partición recibió dos lotes seguidos y que la suma da 1260.

| Tramo | Partición | Orden desde | Orden hasta | Pagos |
|---|---|---|---|---|
| 1 | 1 | 1 | 211 | 211 |
| 2 | 2 | 212 | 421 | 210 |
| 3 | 1 | 422 | 842 | 421 |
| 4 | 0 | 843 | 1052 | 210 |
| 5 | 2 | 1053 | 1260 | 208 |

**Registro de asignaciones, pasos 4, 5 y 6**

Estos son los de la corrida del RECORRIDO. Qué ventana recibe qué partición varía. Debe coincidir el conteo por escenario y que la ventana sin partición no muestra pagos en el paso 6.

| Escenario | Ventana 2 | Ventana 3 | Ventana 4 | Ventana 5 |
|---|---|---|---|---|
| Un consumidor | 0, 1 y 2 | | | |
| Dos consumidores | 0 y 1 | 2 | | |
| Cuatro consumidores | 0 | 1 | Ninguna | 2 |
| Cuentas que mostró cada ventana en el paso 6 | CTA-1002 y CTA-1004 | CTA-1001 y CTA-1003 | Ninguna | CTA-1010 |

**Lag del grupo liquidacion**

| Momento | Partición 0 CURRENT-OFFSET y LAG | Partición 1 CURRENT-OFFSET y LAG | Partición 2 CURRENT-OFFSET y LAG |
|---|---|---|---|
| Paso 7, grupo detenido | 8 y 2 | 8 y 4 | 4 y 1 |
| Paso 8, intento con consumidor conectado | 8 y 2, o 10 y 0 si ya pasó la confirmación automática | 8 y 4, o 12 y 0 | 4 y 1, o 5 y 0 |
| Paso 9, después de --dry-run | 10 y 0 | 12 y 0 | 5 y 0 |
| Paso 9, después de --execute | 0 y 10 | 0 y 12 | 0 y 5 |
| Paso 10, después de reprocesar | 10 y 0 | 12 y 0 | 5 y 0 |

**Throughput pico, paso 11**

| Dato | Valor | Operación |
|---|---|---|
| Pagos por segundo en hora pico | 4500 | Dato de `datos/act02-trafico.txt` |
| Tamaño medio de un pago en bytes | 850 | Dato de `datos/act02-trafico.txt` |
| Throughput pico en mensajes/s | 4500 | Un pago es un mensaje |
| Throughput pico en bytes/s | 3.825.000 | 4500 por 850 |
| Bytes que tomaste como un MB | 1.000.000 o 1.048.576 | Lo elige el alumno y lo anota |
| Throughput pico en MB/s | 3,825 o unos 3,65 | 3.825.000 dividido por el valor anterior |

**Salidas de la CLI.** El alumno pega las suyas. Las de referencia están en la Salida real de cada paso.

**Preguntas**

1. La clave decide la partición, así que todos los pagos de una cuenta van a la misma y quedan en el orden en que se publicaron. Kafka ordena dentro de cada partición. El consumidor entrega una partición tras otra, por eso las líneas no siguen el orden del archivo.
2. El productor junta pagos en lotes y manda cada lote completo a una partición. Cuando el lote se cierra elige otra al azar. Por eso salen tramos de unos 210 pagos, y una partición puede recibir dos tramos seguidos.
3. Una partición la lee un solo consumidor del grupo. Con tres particiones solo trabajan tres consumidores y el cuarto queda de reserva. Con cinco, dos quedarían sin partición.
4. En el paso 8 falló porque el grupo tenía un consumidor conectado y Kafka solo reposiciona un grupo inactivo. El comando salió con código 0, el error estaba en el texto. En el paso 9 el grupo estaba detenido y el cambio se aplicó.
5. Leyó los 27 pagos desde el principio, porque el grupo quedó en 0 y retomó desde ahí. Una aplicación que procesa pagos los procesaría de nuevo, así que tiene que tolerar duplicados.
6. Los mensajes por segundo son los pagos por segundo. Se multiplica por el tamaño medio y da bytes por segundo. Se divide por los bytes que se toman como un MB y da MB por segundo.

## Criterio de logro

Entregable, tal como está en el temario.

> Tabla de predicciones por cuenta y partición, registro de asignaciones, medición del lag, evidencia de reposicionamiento y cálculo del throughput pico para un escenario de tráfico dado.

Criterio de logro, tal como está en el temario.

> Los eventos de una cuenta permanecen ordenados en una partición, y se explica la distribución por lotes sin clave, por qué el cuarto consumidor no recibe particiones y el reproceso tras reposicionar. El cálculo convierte correctamente mensajes/s y tamaño medio en volumen de datos por segundo.

`verificar.sh` comprueba que `pagos-act02` tiene 3 particiones y los 27 pagos, que cada cuenta está en una sola partición, con su clave y en orden, que `pagos-act02-sin-clave` tiene los 1260 pagos en más de una partición y que `liquidacion` confirmó los 27 pagos con lag 0. No cambia nada y se puede repetir. No revisa el cálculo del paso 11 ni las explicaciones. Esas se revisan en la bitácora, con las respuestas de arriba. Los valores de la línea de `pagos-act02-sin-clave` cambian de una corrida a otra.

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

Si sale `[ERROR]`, la línea `Pista` nombra los pasos como R1 a R9. R1 a R5 son los pasos 1 a 5, R5b es el paso 6, R6 es el paso 7, R7 es el paso 8, R8 es el paso 9 y R9 es el paso 10.

## Si el grupo se atrasa

Puedes mostrar en pantalla en vez de que cada uno lo haga.
- Los pasos 5 y 6, que piden cinco ventanas. Con la Salida real de esos pasos se ve el reparto y la ventana callada.
- El paso 8. Basta con mostrar el error con código 0 y el describe que no volvió a 0.
- El comando de los tramos del paso 3, que tarda de 15 a 25 s en Windows.

El paso 11 no se puede saltar, porque ACT-04 parte de ese número. Lleva cinco minutos y no necesita Kafka.

Usa `restaurar.sh` cuando un alumno no alcanza a terminar o su estado quedó roto y debe seguir con ACT-03. Antes debe detener con Ctrl+C todo consumidor abierto, porque el script empieza ejecutando `preparar.sh` y este se detiene si hay consumidores conectados.

```
bash practicas/ACT-02-claves-particiones-grupos/restaurar.sh
```

Lo que hace de verdad, en orden. Ejecuta `preparar.sh`, que borra los dos topics y los dos grupos de ACT-02. Crea `pagos-act02` y `pagos-act02-sin-clave` con 3 particiones. Publica `act02-con-clave.txt` con clave y `act02-sin-clave.txt` sin clave, y se detiene si los pagos sin clave cayeron en una sola partición, pidiendo ejecutarlo de nuevo. Publica `act02-durante-r5.txt`, hace que el grupo `liquidacion` lea esos 20 pagos con un solo consumidor, publica `act02-con-clave-tarde.txt`, reposiciona el grupo al principio y reprocesa los 27. Termina con `[OK] ACT-02 restaurada en su estado final` solo si el grupo quedó con 27 leídos y lag 0. No levanta los cuatro consumidores, no deja registro de asignaciones y no hace el cálculo del paso 11. Ese estado pasa `verificar.sh`, pero el alumno igual debe completar la bitácora con las salidas de esta guía y hacer el cálculo.
