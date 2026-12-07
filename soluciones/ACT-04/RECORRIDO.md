# ACT-04 · Recorrido verificado

Material del instructor. Cada bloque es la salida real de una corrida hecha el 29 de
noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1, .NET 10 y
Confluent.Kafka 2.16. Los comandos se escriben desde la raíz del repo.

Cada aplicación corrió en su propia terminal, un proceso aparte cuya salida se muestra
entre `----- terminal` y `----- fin terminal`. "Ctrl+C" se envió como SIGINT. La línea
`<<< t=... >>>` marca los segundos desde R1. Las líneas entre paréntesis son anotaciones
del registro. De las terminales largas se muestran las líneas que se indican. Solo se
quitó una línea de R7, el aviso "Killed" del script que registra.

preparar.sh ya dejó las aplicaciones compiladas en apps/ con bin/compilar.sh, y se
ejecuta la dll. Así las terminales no compilan a la vez y hay un solo proceso en cada una.

## Punto de partida

```
$ bash practicas/ACT-04-escalar-y-dimensionar/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Compilando las aplicaciones
[OK] productor compilado en apps/productor
[OK] consumidor compilado en apps/consumidor
[INFO] Se borra el grupo liquidacion-act04 y sus offsets
[INFO] Se borra el grupo liquidacion-act04-earliest y sus offsets
[INFO] Se borra el grupo liquidacion-act04-latest y sus offsets
[INFO] Se borra el topic pagos-act04 y sus eventos
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-earliest.txt
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-latest.txt
[OK] ACT-04 en su punto de partida. No existen el topic pagos-act04, los grupos de la práctica ni los archivos mi-*
```

## Recorrido R1 a R10

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act04 --partitions 3 --replication-factor 1
Created topic pagos-act04.
$ cp practicas/ACT-04-escalar-y-dimensionar/plantillas/productor.json practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
$ cp practicas/ACT-04-escalar-y-dimensionar/plantillas/consumidor.json practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json
```

### R2

```

<<< t=1 s >>>
[productor] $ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
----- terminal productor, primeras líneas -----
[INFO] Publicando pagos sin parar en el topic pagos-act04 por 127.0.0.1:32100. Ctrl+C para detener.
[OK] Entregado cuenta=CTA-1001 partición=1 offset=0
[OK] Entregado cuenta=CTA-1002 partición=0 offset=0
[OK] Entregado cuenta=CTA-1010 partición=2 offset=0
[OK] Entregado cuenta=CTA-1001 partición=1 offset=1
[OK] Entregado cuenta=CTA-1002 partición=0 offset=1
[OK] Entregado cuenta=CTA-1010 partición=2 offset=1
----- sigue publicando -----
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:11
pagos-act04:1:11
pagos-act04:2:10
(5 s después)
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:20
pagos-act04:1:20
pagos-act04:2:20
```

### R3

```

<<< t=13 s >>>
[c1] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c1
(c1 recibe el reparto nuevo 3.2 s después)
----- terminal c1, primeras líneas -----
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [OK] partición=2 offset=0 clave=CTA-1010 monto=9245.64 COP
c1 [OK] partición=2 offset=1 clave=CTA-1010 monto=34835.45 COP
c1 [OK] partición=2 offset=2 clave=CTA-1010 monto=36689.53 COP
----- sigue leyendo -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          28              33              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          29              34              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          28              33              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         3               -               pagos-act04:0,1,2    -               -                   
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --state

GROUP             COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE                #MEMBERS
liquidacion-act04 127.0.0.1:32101  (0)      range                Stable               1
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --list --type | grep -E 'GROUP|liquidacion-act04'
GROUP                                   TYPE                
liquidacion-act04                       Classic             
```

### R4

```

<<< t=24 s >>>
[c2] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c2
(c1 recibe el reparto nuevo 1.3 s después)
----- terminal c1, solo líneas [INFO] -----
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
----- fin terminal c1 -----
----- terminal c2, solo líneas [INFO] -----
c2 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c2 [INFO] Recibe particiones 0, 1
----- fin terminal c2 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          46              48              2               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          46              48              2               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          44              47              3               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka         2               -               pagos-act04:0,1      -               -                   
```

### R5

```

<<< t=32 s >>>
[c3] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c3
(c1 recibe el reparto nuevo 3.0 s después)
----- terminal c1, solo líneas [INFO] -----
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
----- fin terminal c1 -----
----- terminal c2, solo líneas [INFO] -----
c2 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c2 [INFO] Recibe particiones 0, 1
c2 [INFO] Entrega particiones 0, 1
c2 [INFO] Recibe particiones 0
----- fin terminal c2 -----
----- terminal c3, solo líneas [INFO] -----
c3 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c3 [INFO] Recibe particiones 1
----- fin terminal c3 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     2          60              62              2               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          58              63              5               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     0          62              62              0               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka         1               -               pagos-act04:1        -               -                   
liquidacion-act04 rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka         1               -               pagos-act04:0        -               -                   
(memoria residente en MB según ps)
productor  78 MB
c1         71 MB
c2         71 MB
c3         70 MB
```

### R6

```

<<< t=56 s >>>
[c2] Ctrl+C
(c1 recibe el reparto nuevo 3.2 s después)
----- terminal c1, solo líneas [INFO] -----
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
----- fin terminal c1 -----
----- terminal c3, solo líneas [INFO] -----
c3 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c3 [INFO] Recibe particiones 1
c3 [INFO] Entrega particiones 1
c3 [INFO] Recibe particiones 0, 1
----- fin terminal c3 -----
----- terminal c2, final -----
c2 [INFO] Deteniendo el consumidor
c2 [INFO] Entrega particiones 0
c2 [OK] Consumidor cerrado
----- fin terminal c2 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          97              101             4               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          98              101             3               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          100             100             0               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka         2               -               pagos-act04:0,1      -               -                   
```

### R7

```

<<< t=65 s >>>
$ pkill -9 -f Aplicacion:Nombre=c3
(pkill es de macOS y Linux. La orden para Windows está en las notas del final)
(3 s después, la CLI aún muestra a c3)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          97              109             12              rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          98              109             11              rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          108             109             1               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
(c1 recibe el reparto nuevo 12.0 s después)
----- terminal c1, solo líneas [INFO] -----
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 0, 1, 2
----- fin terminal c1 -----
----- terminal c3, final -----
c3 [OK] partición=1 offset=102 clave=CTA-1001 monto=31921.07 COP
c3 [OK] partición=0 offset=102 clave=CTA-1002 monto=10563.04 COP
----- fin terminal c3 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          124             130             6               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          124             130             6               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          124             129             5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         3               -               pagos-act04:0,1,2    -               -                   
(pagos que c3 ya había impreso y c1 volvió a imprimir: 11)
```

### R8

```

<<< t=83 s >>>
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:133
pagos-act04:1:133
pagos-act04:2:132
[earliest] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Kafka:group.id=liquidacion-act04-earliest --Kafka:auto.offset.reset=earliest --Aplicacion:Nombre=earliest | tee -i practicas/ACT-04-escalar-y-dimensionar/mi-earliest.txt
[latest] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Kafka:group.id=liquidacion-act04-latest --Kafka:auto.offset.reset=latest --Aplicacion:Nombre=latest | tee -i practicas/ACT-04-escalar-y-dimensionar/mi-latest.txt
[earliest] Ctrl+C
[latest] Ctrl+C
----- terminal earliest, primeras 8 líneas de 475 -----
earliest [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04-earliest. Ctrl+C para detener.
earliest [INFO] Recibe particiones 0, 1, 2
earliest [OK] partición=2 offset=0 clave=CTA-1010 monto=9245.64 COP
earliest [OK] partición=2 offset=1 clave=CTA-1010 monto=34835.45 COP
earliest [OK] partición=2 offset=2 clave=CTA-1010 monto=36689.53 COP
earliest [OK] partición=2 offset=3 clave=CTA-1010 monto=31182.88 COP
earliest [OK] partición=2 offset=4 clave=CTA-1010 monto=48324.94 COP
earliest [OK] partición=2 offset=5 clave=CTA-1010 monto=15996.87 COP
----- final -----
earliest [INFO] Deteniendo el consumidor
earliest [INFO] Entrega particiones 0, 1, 2
earliest [OK] Consumidor cerrado
----- fin terminal earliest -----
----- terminal latest, primeras 8 líneas de 61 -----
latest [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04-latest. Ctrl+C para detener.
latest [INFO] Recibe particiones 0, 1, 2
latest [OK] partición=1 offset=138 clave=CTA-1001 monto=11604.83 COP
latest [OK] partición=0 offset=138 clave=CTA-1002 monto=16148.62 COP
latest [OK] partición=2 offset=138 clave=CTA-1010 monto=25015.79 COP
latest [OK] partición=1 offset=139 clave=CTA-1001 monto=43778.52 COP
latest [OK] partición=0 offset=139 clave=CTA-1002 monto=37109.55 COP
latest [OK] partición=2 offset=139 clave=CTA-1010 monto=6413.28 COP
----- final -----
latest [INFO] Deteniendo el consumidor
latest [INFO] Entrega particiones 0, 1, 2
latest [OK] Consumidor cerrado
----- fin terminal latest -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-earliest

Consumer group 'liquidacion-act04-earliest' has no active members.

GROUP                      TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04-earliest pagos-act04     0          157             158             1               -               -               -
liquidacion-act04-earliest pagos-act04     1          157             159             2               -               -               -
liquidacion-act04-earliest pagos-act04     2          156             158             2               -               -               -
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-latest

Consumer group 'liquidacion-act04-latest' has no active members.

GROUP                    TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04-latest pagos-act04     0          157             160             3               -               -               -
liquidacion-act04-latest pagos-act04     1          157             160             3               -               -               -
liquidacion-act04-latest pagos-act04     2          156             159             3               -               -               -
```

### R9

```

<<< t=101 s >>>
[c1] Ctrl+C
[productor] Ctrl+C
----- terminal productor, final -----
[OK] Entregado cuenta=CTA-1010 partición=2 offset=159
[INFO] Deteniendo el productor
[OK] 480 pagos entregados
----- fin terminal productor -----
[c4] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c4 --Aplicacion:DemoraMs=50
(primera medición, IntervaloMs 200)
[p2] $ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
$ for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
01:56:01
lag 14
01:56:06
lag 14
01:56:11
lag 13
01:56:16
lag 13
01:56:21
lag 14
(tramo de 25 s. El productor entregó 4.8 pagos por segundo y c4 procesó 4.8)
[p2] Ctrl+C
(segunda medición, IntervaloMs 20)
[p3] $ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json --Aplicacion:IntervaloMs=20
$ for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
01:56:33
lag 215
01:56:38
lag 295
01:56:43
lag 374
01:56:48
lag 447
01:56:53
lag 525
(tramo de 25 s. El productor entregó 34.0 pagos por segundo y c4 procesó 18.7)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          416             586             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          416             586             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          415             585             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
```

### R10

```

<<< t=172 s >>>
[p3] Ctrl+C
[c4] Ctrl+C
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

Consumer group 'liquidacion-act04' has no active members.

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          418             586             168             -               -               -
liquidacion-act04 pagos-act04     1          418             587             169             -               -               -
liquidacion-act04 pagos-act04     2          416             585             169             -               -               -
[c5] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c5
[c5] Ctrl+C
----- terminal c5, solo líneas [INFO] -----
c5 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c5 [INFO] Recibe particiones 0, 1, 2
c5 [INFO] Deteniendo el consumidor
c5 [INFO] Entrega particiones 0, 1, 2
----- fin terminal c5 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

Consumer group 'liquidacion-act04' has no active members.

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          586             586             0               -               -               -
liquidacion-act04 pagos-act04     1          587             587             0               -               -               -
liquidacion-act04 pagos-act04     2          585             585             0               -               -               -
```

## Tiempo

R1 a R10 tomó 181 s, dirigido por script. Con session.timeout.ms en 45 s eran 215 s. De ese
tiempo, 12 s son la espera de R7 y cerca de 64 s son las dos mediciones de R9. El tiempo de
un alumno no está medido.

## Estado final

```
$ bash practicas/ACT-04-escalar-y-dimensionar/verificar.sh
[OK] mi-productor.json existe
[OK] mi-consumidor.json existe
[OK] El topic pagos-act04 tiene 3 particiones
[OK] El productor está detenido
[OK] El topic pagos-act04 tiene 1758 pagos en 3 particiones (p0=586 p1=587 p2=585)
[OK] El grupo liquidacion-act04 no tiene consumidores conectados
[OK] El grupo liquidacion-act04 confirmó los 1758 pagos (lag 0)
[OK] El grupo liquidacion-act04-earliest existe
[OK] Con earliest el primer offset de cada partición fue 0 (0:0 1:0 2:0)
[OK] El grupo liquidacion-act04-latest existe
[OK] Con latest el primer offset fue posterior al inicio (0:138 1:138 2:138)

[OK] ACT-04 completa
exit=0
```

## Notas para la guía del instructor

### Reparto

| Paso | Grupo | Reparto en esta corrida | Tiempo hasta que c1 recibe el reparto nuevo |
|---|---|---|---|
| R3 | c1 | c1 con 0, 1 y 2 | 3,2 s desde el comando |
| R4 | c1 y c2 | c1 con 2, c2 con 0 y 1 | 1,3 s desde el comando |
| R5 | c1, c2 y c3 | una partición cada uno | 3,0 s desde el comando |
| R6 | c1 y c3 | c1 con 2, c3 con 0 y 1 | 3,2 s desde Ctrl+C |
| R7 | c1 | c1 con 0, 1 y 2 | 12,0 s desde kill -9 |

- En cada cambio todos entregan todo lo que tienen y reciben de nuevo. En R5, c1 entrega
  la partición 2 y vuelve a recibir la misma. Mientras tanto nadie del grupo lee.
- El reparto no sigue el orden de arranque. Cambia de una corrida a otra.
- Con 3 particiones y 3 consumidores no queda ninguno sin trabajo. Un cuarto quedaría sin
  partición, como en R5 de ACT-02.

### R6 contra R7

- Con Ctrl+C el consumidor avisa que sale. El grupo reparte en el siguiente latido de los
  demás, que es cada 3 s por defecto. En las corridas se vio entre 1 y 3,2 s.
- Con kill -9 no avisa. El grupo espera session.timeout.ms, 10 s en la plantilla y 45 s si no
  se fija. Hay que sumar el latido siguiente de c1, que es cada 3 s. Durante ese tiempo la CLI sigue mostrando a c3 y el lag de sus particiones crece.
- c3 leyó hasta 5 s de pagos que no llegó a confirmar. c1 volvió a leer 11 pagos que c3 ya
  había impreso. Es la entrada a ACT-05.
- En macOS `pkill -f` con el nombre encuentra el proceso. Git Bash no trae pkill. En Windows
  se mata solo a c3 desde otra ventana de Git Bash con esta orden, que hace lo mismo.
  Se ejecutó el 29 de noviembre de 2026 en Windows y mató solo a c3. Falta probarla con la ventana abierta.

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*Aplicacion:Nombre=c3*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

### auto.offset.reset

- El fin del topic antes de arrancar era 133, 133 y 132. earliest empezó en 0 en las tres
  particiones. latest empezó en 138 en las tres. No leyó ningún pago anterior a su arranque.
- latest se salta también los pagos que llegan entre el comando y la asignación. En esta
  corrida fueron 5 o 6 por partición.
- La opción solo actúa porque los dos grupos son nuevos. Si se repite con el mismo grupo,
  retoma donde quedó.
- `tee -i` ignora Ctrl+C, así el archivo queda completo. En Windows se probó por consola SSH
  (29 de noviembre de 2026 en Windows). Con -i el archivo llega a Consumidor cerrado y sin -i se corta antes. Sigue sin
  probar en la ventana de Git Bash del escritorio.

### R9

- Con DemoraMs en 50 un consumidor procesa unos 19 pagos por segundo. Son dos mediciones de
  20 s cada una, entre la primera y la última lectura.
- Con IntervaloMs 200 el productor entregó 4,8 por segundo y c4 procesó los mismos 4,8. El
  lag quedó en 13 o 14. Un consumidor lento no genera lag si alcanza a lo que llega. El
  valor que se ve depende del momento dentro de la confirmación automática, que es cada 5 s.
- Con IntervaloMs 20 el productor entregó 34,0 por segundo y c4 procesó 18,7. El lag pasó de
  215 a 525 en las cinco lecturas, unos 15 por segundo.
- Tres consumidores iguales procesarían cerca de 57 por segundo, si el reparto es parejo.
  Es una cuenta y no una medición.

### Protocolo de grupo

- `--list --type` muestra Classic y `--describe --state` muestra la estrategia range. Por
  eso las columnas de época muestran "-". Es el valor por defecto de librdkafka 2.16 y no
  se cambió.

### Memoria

Memoria residente según ps, en R5, con las cuatro terminales abiertas.

| Terminal | Memoria |
|---|---|
| productor | 78 MB |
| c1 | 71 MB |
| c2 | 71 MB |
| c3 | 70 MB |

Las cuatro suman 290 MB. Con dotnet run sumaban 868 MB en la corrida del 28 de noviembre de 2026 en la Mac.

### Cálculo de particiones

- Los datos están en datos/act04-capacidades.txt, sin la respuesta.
- Por producción, 4500 por 850 bytes son 3,825 MB/s. Con 1,5 MB/s por partición son 2,55,
  es decir 3 particiones.
- Por consumo, 4500 entre 1000 son 4,5, es decir 5 particiones.
- Manda el mayor. Se necesitan 5 y el laboratorio tiene 3. Con 3 particiones el consumo
  llega a 3000 pagos por segundo y el lag crecería 1500 por segundo en la hora pico.
- El MB es de 1 000 000 de bytes. Con 1 048 576 el resultado es el mismo.
