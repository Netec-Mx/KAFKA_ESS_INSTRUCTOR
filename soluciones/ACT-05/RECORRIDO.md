# ACT-05 · Recorrido verificado

Material del instructor. Cada bloque es la salida real de una corrida hecha el 29 de
noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1, .NET 10 y Confluent.Kafka
2.16. Los comandos se escriben desde la raíz del repo.

Cada consumidor corrió en su propia terminal, un proceso aparte cuya salida se muestra
entre `----- terminal` y `----- fin terminal`. "Ctrl+C" se envió como SIGINT. La línea
`<<< t=... >>>` marca los segundos desde R1. Las líneas entre paréntesis son anotaciones
del registro. Las ediciones de Procesador.cs las hizo el script, con las líneas de la
versión completa, y se muestran como diferencia. Se quitó una línea
de R3, un aviso del script que registra y no de la práctica.

## Punto de partida

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Compilando la aplicación
[OK] consumidor-saldos compilado en apps/consumidor-saldos
[INFO] Se borra el grupo saldos-act05 y sus offsets
[INFO] Se borra el topic pagos-act05 y sus eventos
[INFO] Se borra el topic pagos-act05-errores y sus eventos
[INFO] Se borra practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
[OK] ACT-05 en su punto de partida. No existen los topics pagos-act05 y pagos-act05-errores, el grupo saldos-act05 ni los archivos mi-*.json
```

## Recorrido R1 a R7

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05 --partitions 3 --replication-factor 1
Created topic pagos-act05.
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05-errores --partitions 1 --replication-factor 1
Created topic pagos-act05-errores.
$ cp practicas/ACT-05-fallas-sin-perder-pagos/plantillas/consumidor.json practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act05-pagos.txt
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05
pagos-act05:0:14
pagos-act05:1:13
pagos-act05:2:13
```

### R2

```

<<< t=3 s >>>
[r2a] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
$ pkill -9 -f ConsumidorSaldos.dll
(pkill es de macOS y Linux. La orden para Windows está en las notas del final)
----- terminal r2a -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 0. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=0 id=a0500000-0000-4000-8000-000000000003 cuenta=CTA-1010 monto=38000.00 saldo=38000.00
[OK] partición=2 offset=1 id=a0500000-0000-4000-8000-000000000006 cuenta=CTA-1010 monto=48000.00 saldo=86000.00
[OK] partición=2 offset=2 id=a0500000-0000-4000-8000-000000000009 cuenta=CTA-1010 monto=80000.00 saldo=166000.00
[OK] partición=2 offset=3 id=a0500000-0000-4000-8000-000000000010 cuenta=CTA-1010 monto=97000.00 saldo=263000.00
[OK] partición=2 offset=4 id=a0500000-0000-4000-8000-000000000015 cuenta=CTA-1010 monto=112000.00 saldo=375000.00
[INFO] Confirmado partición=2 offset=5
[OK] partición=2 offset=5 id=a0500000-0000-4000-8000-000000000017 cuenta=CTA-1010 monto=49000.00 saldo=424000.00
[OK] partición=2 offset=6 id=a0500000-0000-4000-8000-000000000020 cuenta=CTA-1010 monto=64000.00 saldo=488000.00
[OK] partición=2 offset=7 id=a0500000-0000-4000-8000-000000000022 cuenta=CTA-1010 monto=29000.00 saldo=517000.00
----- fin terminal r2a -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          -               14              -               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          -               13              -               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          5               13              8               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
[r2b] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
(primer pago de r2b a los 9 s)
[r2b] Ctrl+C
----- terminal r2b -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 8. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=5 id=a0500000-0000-4000-8000-000000000017 cuenta=CTA-1010 monto=49000.00 saldo=566000.00
[OK] partición=2 offset=6 id=a0500000-0000-4000-8000-000000000020 cuenta=CTA-1010 monto=64000.00 saldo=630000.00
[OK] partición=2 offset=7 id=a0500000-0000-4000-8000-000000000022 cuenta=CTA-1010 monto=29000.00 saldo=659000.00
[OK] partición=2 offset=8 id=a0500000-0000-4000-8000-000000000027 cuenta=CTA-1010 monto=88000.00 saldo=747000.00
[OK] partición=2 offset=9 id=a0500000-0000-4000-8000-000000000030 cuenta=CTA-1010 monto=87000.00 saldo=834000.00
[INFO] Confirmado partición=2 offset=10
[OK] partición=2 offset=10 id=a0500000-0000-4000-8000-000000000032 cuenta=CTA-1010 monto=96000.00 saldo=930000.00
[OK] partición=2 offset=11 id=a0500000-0000-4000-8000-000000000035 cuenta=CTA-1010 monto=90000.00 saldo=1020000.00
[OK] partición=2 offset=12 id=a0500000-0000-4000-8000-000000000037 cuenta=CTA-1010 monto=113000.00 saldo=1133000.00
[OK] partición=1 offset=0 id=a0500000-0000-4000-8000-000000000001 cuenta=CTA-1001 monto=37000.00 saldo=37000.00
[OK] partición=1 offset=1 id=a0500000-0000-4000-8000-000000000004 cuenta=CTA-1001 monto=32000.00 saldo=69000.00
[INFO] Confirmado partición=1 offset=2
[INFO] Confirmado partición=2 offset=13
[OK] partición=1 offset=2 id=a0500000-0000-4000-8000-000000000008 cuenta=CTA-1001 monto=36000.00 saldo=105000.00
[OK] partición=1 offset=3 id=a0500000-0000-4000-8000-000000000011 cuenta=CTA-1001 monto=91000.00 saldo=196000.00
[OK] partición=1 offset=4 id=a0500000-0000-4000-8000-000000000014 cuenta=CTA-1001 monto=99000.00 saldo=295000.00
[OK] partición=1 offset=5 id=a0500000-0000-4000-8000-000000000018 cuenta=CTA-1001 monto=13000.00 saldo=308000.00
[OK] partición=1 offset=6 id=a0500000-0000-4000-8000-000000000019 cuenta=CTA-1001 monto=57000.00 saldo=365000.00
[INFO] Confirmado partición=1 offset=7
[OK] partición=1 offset=7 id=a0500000-0000-4000-8000-000000000024 cuenta=CTA-1001 monto=19000.00 saldo=384000.00
[OK] partición=1 offset=8 id=a0500000-0000-4000-8000-000000000026 cuenta=CTA-1001 monto=103000.00 saldo=487000.00
[OK] partición=1 offset=9 id=a0500000-0000-4000-8000-000000000029 cuenta=CTA-1001 monto=11000.00 saldo=498000.00
[OK] partición=1 offset=10 id=a0500000-0000-4000-8000-000000000033 cuenta=CTA-1001 monto=50000.00 saldo=548000.00
[OK] partición=1 offset=11 id=a0500000-0000-4000-8000-000000000034 cuenta=CTA-1001 monto=56000.00 saldo=604000.00
[INFO] Confirmado partición=1 offset=12
[OK] partición=1 offset=12 id=a0500000-0000-4000-8000-000000000039 cuenta=CTA-1001 monto=84000.00 saldo=688000.00
[OK] partición=0 offset=0 id=a0500000-0000-4000-8000-000000000002 cuenta=CTA-1002 monto=110000.00 saldo=110000.00
[OK] partición=0 offset=1 id=a0500000-0000-4000-8000-000000000005 cuenta=CTA-1002 monto=116000.00 saldo=226000.00
[OK] partición=0 offset=2 id=a0500000-0000-4000-8000-000000000007 cuenta=CTA-1002 monto=51000.00 saldo=277000.00
[OK] partición=0 offset=3 id=a0500000-0000-4000-8000-000000000012 cuenta=CTA-1002 monto=119000.00 saldo=396000.00
[INFO] Confirmado partición=0 offset=4
[INFO] Confirmado partición=1 offset=13
[OK] partición=0 offset=4 id=a0500000-0000-4000-8000-000000000013 cuenta=CTA-1002 monto=34000.00 saldo=430000.00
[OK] partición=0 offset=5 id=a0500000-0000-4000-8000-000000000016 cuenta=CTA-1002 monto=60000.00 saldo=490000.00
[OK] partición=0 offset=6 id=a0500000-0000-4000-8000-000000000021 cuenta=CTA-1002 monto=115000.00 saldo=605000.00
[OK] partición=0 offset=7 id=a0500000-0000-4000-8000-000000000023 cuenta=CTA-1002 monto=44000.00 saldo=649000.00
[OK] partición=0 offset=8 id=a0500000-0000-4000-8000-000000000025 cuenta=CTA-1002 monto=53000.00 saldo=702000.00
[INFO] Confirmado partición=0 offset=9
[OK] partición=0 offset=9 id=a0500000-0000-4000-8000-000000000028 cuenta=CTA-1002 monto=86000.00 saldo=788000.00
[OK] partición=0 offset=10 id=a0500000-0000-4000-8000-000000000031 cuenta=CTA-1002 monto=54000.00 saldo=842000.00
[OK] partición=0 offset=11 id=a0500000-0000-4000-8000-000000000036 cuenta=CTA-1002 monto=72000.00 saldo=914000.00
[OK] partición=0 offset=12 id=a0500000-0000-4000-8000-000000000038 cuenta=CTA-1002 monto=107000.00 saldo=1021000.00
[OK] partición=0 offset=13 id=a0500000-0000-4000-8000-000000000040 cuenta=CTA-1002 monto=71000.00 saldo=1092000.00
[INFO] Confirmado partición=0 offset=14
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
----- fin terminal r2b -----
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00     1092000.00           0.00
CTA-1010        991000.00     1133000.00      142000.00
Pagos aplicados más de una vez, 3
  a0500000-0000-4000-8000-000000000017 CTA-1010 49000.00
  a0500000-0000-4000-8000-000000000020 CTA-1010 64000.00
  a0500000-0000-4000-8000-000000000022 CTA-1010 29000.00
Pagos sin aplicar, 0
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          14              14              0               -               -               -
saldos-act05    pagos-act05     1          13              13              0               -               -               -
saldos-act05    pagos-act05     2          13              13              0               -               -               -
```

### R3

```

<<< t=32 s >>>
(intento 1)
$ rm practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute

GROUP           TOPIC           PARTITION  NEW-OFFSET
saldos-act05    pagos-act05     2          0
saldos-act05    pagos-act05     0          0
saldos-act05    pagos-act05     1          0
[r3a1] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=8000
(se repite el describe hasta que los confirmados superan a los pagos impresos)
$ pkill -9 -f ConsumidorSaldos.dll
----- terminal r3a1 -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 0. Ctrl+C para detener.
[INFO] Confirmación automática
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=0 id=a0500000-0000-4000-8000-000000000002 cuenta=CTA-1002 monto=110000.00 saldo=110000.00
[INFO] Confirmado automático partición=0 offset=1
----- fin terminal r3a1 -----
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          2               14              12              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          0               13              13              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          0               13              13              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
(impresos 1, confirmados 2)
(intentos hasta la pérdida, 1. Se logró, si)
[r3b] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=300
(primer pago de r3b a los 9 s)
[r3b] Ctrl+C
----- terminal r3b, primeras 8 líneas y final -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 1. Ctrl+C para detener.
[INFO] Confirmación automática
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=2 id=a0500000-0000-4000-8000-000000000007 cuenta=CTA-1002 monto=51000.00 saldo=161000.00
[INFO] Confirmado automático partición=0 offset=3
[OK] partición=0 offset=3 id=a0500000-0000-4000-8000-000000000012 cuenta=CTA-1002 monto=119000.00 saldo=280000.00
[OK] partición=0 offset=4 id=a0500000-0000-4000-8000-000000000013 cuenta=CTA-1002 monto=34000.00 saldo=314000.00
[OK] partición=0 offset=5 id=a0500000-0000-4000-8000-000000000016 cuenta=CTA-1002 monto=60000.00 saldo=374000.00
...
[INFO] Confirmado automático partición=1 offset=13
[INFO] Confirmado automático partición=2 offset=13
[OK] Consumidor cerrado
----- fin terminal r3b -----
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00      976000.00     -116000.00
CTA-1010        991000.00      991000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 1
  a0500000-0000-4000-8000-000000000005 CTA-1002 116000.00
```

### R4

```

<<< t=71 s >>>
(Procesador.cs editado en el punto 1)
  44,45c44,48
  <         // COMPLETAR ACT-05. Si _libro ya tiene aplicado el Id de este pago, no lo aplique otra vez.
  <         // Avise con un [INFO] que lo salta y devuelva true para seguir con el siguiente.
  ---
  >         if (_libro.YaAplicado(pago.Id))
  >         {
  >             _salida.Normal($"[INFO] {donde} id={pago.Id} ya estaba aplicado, se salta");
  >             return true;
  >         }
$ bash bin/compilar.sh consumidor-saldos
[OK] consumidor-saldos compilado en apps/consumidor-saldos
$ rm practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute

GROUP           TOPIC           PARTITION  NEW-OFFSET
saldos-act05    pagos-act05     2          0
saldos-act05    pagos-act05     0          0
saldos-act05    pagos-act05     1          0
[r4a] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
$ pkill -9 -f ConsumidorSaldos.dll
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          5               14              9               rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          0               13              13              rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          0               13              13              rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
[r4b] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
(primer pago de r4b a los 8 s)
[r4b] Ctrl+C
----- terminal r4b, primeras 12 líneas y final -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 8. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[INFO] partición=0 offset=5 id=a0500000-0000-4000-8000-000000000016 ya estaba aplicado, se salta
[INFO] partición=0 offset=6 id=a0500000-0000-4000-8000-000000000021 ya estaba aplicado, se salta
[INFO] partición=0 offset=7 id=a0500000-0000-4000-8000-000000000023 ya estaba aplicado, se salta
[OK] partición=0 offset=8 id=a0500000-0000-4000-8000-000000000025 cuenta=CTA-1002 monto=53000.00 saldo=702000.00
[OK] partición=0 offset=9 id=a0500000-0000-4000-8000-000000000028 cuenta=CTA-1002 monto=86000.00 saldo=788000.00
[INFO] Confirmado partición=0 offset=10
[OK] partición=0 offset=10 id=a0500000-0000-4000-8000-000000000031 cuenta=CTA-1002 monto=54000.00 saldo=842000.00
[OK] partición=0 offset=11 id=a0500000-0000-4000-8000-000000000036 cuenta=CTA-1002 monto=72000.00 saldo=914000.00
[OK] partición=0 offset=12 id=a0500000-0000-4000-8000-000000000038 cuenta=CTA-1002 monto=107000.00 saldo=1021000.00
...
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
----- fin terminal r4b -----
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00     1092000.00           0.00
CTA-1010        991000.00      991000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 0
```

### R5

```

<<< t=101 s >>>
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act05-mezcla.txt
$ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 40. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=14 id=a0500000-0000-4000-8000-000000000044 cuenta=CTA-1002 monto=102000.00 saldo=1194000.00
[ERROR] Evento inválido en partición=0 offset=15. Motivo, falta monto. El consumidor se detiene.
[INFO] Confirmado partición=0 offset=15
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
(código de salida 1)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          15              18              3               -               -               -
saldos-act05    pagos-act05     1          13              17              4               -               -               -
saldos-act05    pagos-act05     2          13              18              5               -               -               -
```

### R6

```

<<< t=106 s >>>
(Procesador.cs editado en el punto 2)
  36,39c36,44
  <             // COMPLETAR ACT-05. Reemplace estas líneas. Publique en _topicErrores con _productorErrores el valor
  <             // original y el encabezado "motivo", espere la entrega y devuelva true para seguir con el siguiente.
  <             _salida.Error($"[ERROR] Evento inválido en {donde}. Motivo, {motivo}. El consumidor se detiene.");
  <             return false;
  ---
  >             var apartado = new Message<string, string>
  >             {
  >                 Key = evento.Message.Key,
  >                 Value = evento.Message.Value,
  >                 Headers = new Headers { { "motivo", Encoding.UTF8.GetBytes(motivo) } },
  >             };
  >             _productorErrores.ProduceAsync(_topicErrores, apartado).GetAwaiter().GetResult();
  >             _salida.Normal($"[INFO] Evento inválido en {donde}. Motivo, {motivo}. Publicado en {_topicErrores}");
  >             return true;
$ bash bin/compilar.sh consumidor-saldos
[OK] consumidor-saldos compilado en apps/consumidor-saldos
[r6] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
[r6] Ctrl+C
----- terminal r6 -----
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 41. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[INFO] Evento inválido en partición=0 offset=15. Motivo, falta monto. Publicado en pagos-act05-errores
[OK] partición=0 offset=16 id=a0500000-0000-4000-8000-000000000046 cuenta=CTA-1002 monto=62000.00 saldo=1256000.00
[OK] partición=0 offset=17 id=a0500000-0000-4000-8000-000000000049 cuenta=CTA-1002 monto=61000.00 saldo=1317000.00
[OK] partición=1 offset=13 id=a0500000-0000-4000-8000-000000000042 cuenta=CTA-1001 monto=18000.00 saldo=706000.00
[INFO] Evento inválido en partición=1 offset=14. Motivo, no es JSON. Publicado en pagos-act05-errores
[INFO] Confirmado partición=0 offset=18
[INFO] Confirmado partición=1 offset=15
[OK] partición=1 offset=15 id=a0500000-0000-4000-8000-000000000045 cuenta=CTA-1001 monto=92000.00 saldo=798000.00
[OK] partición=1 offset=16 id=a0500000-0000-4000-8000-000000000048 cuenta=CTA-1001 monto=46000.00 saldo=844000.00
[OK] partición=2 offset=13 id=a0500000-0000-4000-8000-000000000041 cuenta=CTA-1010 monto=33000.00 saldo=1024000.00
[OK] partición=2 offset=14 id=a0500000-0000-4000-8000-000000000043 cuenta=CTA-1010 monto=43000.00 saldo=1067000.00
[OK] partición=2 offset=15 id=a0500000-0000-4000-8000-000000000047 cuenta=CTA-1010 monto=12000.00 saldo=1079000.00
[INFO] Confirmado partición=1 offset=17
[INFO] Confirmado partición=2 offset=16
[INFO] Evento inválido en partición=2 offset=16. Motivo, cuenta en null. Publicado en pagos-act05-errores
[OK] partición=2 offset=17 id=a0500000-0000-4000-8000-000000000050 cuenta=CTA-1010 monto=108000.00 saldo=1187000.00
[INFO] Deteniendo el consumidor
[INFO] Confirmado partición=2 offset=18
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
----- fin terminal r6 -----
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05-errores --partition 0 --offset earliest --max-messages 3 --timeout-ms 20000 --formatter-property print.headers=true --formatter-property print.key=true
motivo:falta monto	CTA-1002	{"id":"a0500000-0000-4000-8000-000000000091","cuenta":"CTA-1002","moneda":"COP","fecha":"2026-11-27T12:01:00-05:00"}
motivo:no es JSON	CTA-1001	esto no es un pago
motivo:cuenta en null	CTA-1010	{"id":"a0500000-0000-4000-8000-000000000092","cuenta":null,"monto":5000.00,"moneda":"COP","fecha":"2026-11-27T12:02:00-05:00"}
Processed a total of 3 messages
```

### R7

```

<<< t=117 s >>>
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          18              18              0               -               -               -
saldos-act05    pagos-act05     1          17              17              0               -               -               -
saldos-act05    pagos-act05     2          18              18              0               -               -               -
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt datos/act05-mezcla.txt
cuenta           esperado           real     diferencia
CTA-1001        844000.00      844000.00           0.00
CTA-1002       1317000.00     1317000.00           0.00
CTA-1010       1187000.00     1187000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 0
$ head -5 practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
{
  "saldos": {
    "CTA-1001": 844000.00,
    "CTA-1002": 1317000.00,
    "CTA-1010": 1187000.00
```

## Tiempo

R1 a R7 tomó 118 s, dirigido por script. De ese tiempo, unos 25 s son las tres esperas tras
cada kill -9. El tiempo de un alumno, que además escribe el código, no está medido.

## Estado final

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/verificar.sh
[OK] El punto 1 de Procesador.cs está resuelto
[OK] El punto 2 de Procesador.cs está resuelto
[OK] El topic pagos-act05 tiene los 40 eventos de act05-pagos.txt y los 13 de act05-mezcla.txt
[OK] CTA-1001 tiene el saldo esperado, 844000.00
[OK] CTA-1002 tiene el saldo esperado, 1317000.00
[OK] CTA-1010 tiene el saldo esperado, 1187000.00
[OK] Los 50 pagos válidos están aplicados una sola vez
[OK] pagos-act05-errores tiene los 3 eventos inválidos con su motivo (falta monto;no es JSON;cuenta en null)
[OK] El grupo saldos-act05 no tiene consumidores conectados
[OK] El grupo saldos-act05 confirmó los 53 eventos (lag 0)

[OK] ACT-05 completa
exit=0
```

## Notas para la guía del instructor

### Los tres casos

| Paso | Confirmación | Al morir | Resultado |
|---|---|---|---|
| R2 | manual cada 5, sin el punto 1 | 8 aplicados, 5 confirmados | 3 pagos aplicados dos veces, CTA-1010 con 142000 de más |
| R3 | automática, DemoraMs 8000 | 1 aplicado, 2 confirmados | 1 pago sin aplicar, CTA-1002 con 116000 de menos |
| R4 | manual cada 5, con el punto 1 | 8 aplicados, 5 confirmados | 3 pagos reprocesados que se saltan, saldos exactos |

- Manual después de procesar. Se confirma tarde, así que se repite. Automática. Se confirma lo
  entregado a la aplicación aunque no esté procesado, así que se puede perder.
- El punto 1 cubre los duplicados porque el libro guarda el saldo y el Id en la misma escritura.
  No cubre la pérdida de R3. Para eso se confirma después de procesar.

### R3 paso a paso

- El comando lleva a la vista auto.commit.interval.ms en 1000 y DemoraMs en 8000. Se confirma
  cada segundo lo entregado y cada pago demora 8 s.
- Al imprimirse un [OK] empieza el pago siguiente. Se mata entre 1 y 7 s después. Se logró en
  el primer intento, en el recorrido y en probar.sh.
- Con el describe se comprueba antes de matar. La suma de CURRENT-OFFSET supera en 1 a los
  pagos impresos. El comando tarda cerca de 1 s.
- La aplicación imprime "Confirmado automático" recién al pedir el siguiente evento. Por eso
  la confirmación que causa la pérdida no se ve en la terminal.

| Cuándo mata, desde que empieza el pago | Intentos con pérdida |
|---|---|
| 1 s | 4 de 4 |
| 3 s | 4 de 4 |
| 5 s | 4 de 4 |
| 7 s | 4 de 4 |

- El describe muestra el cambio entre 1,0 y 1,9 s después de empezar el pago. Desde ahí quedan
  de 6,1 a 7,0 s para matar. Son 15 medidas en 3 corridas sin matar.
- La medida la hizo un script. No es el tiempo de un alumno.
- Si el alumno espera de más, el pago se imprime y empieza otro. Puede matar en el siguiente sin
  reiniciar nada.

### Matar el consumidor en Windows

- Git Bash no trae pkill. Esta orden hace lo mismo desde otra ventana de Git Bash.
  Se ejecutó el 29 de noviembre de 2026 en Windows y mató solo al consumidor de saldos. Falta probarla con
  la ventana abierta.

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*ConsumidorSaldos.dll*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

### Espera de 10 s

- Tras cada kill -9 el reinicio procesa su primer pago a los 8 o 9 s, por session.timeout.ms
  en 10000. Con el valor por defecto eran 43 s. Son tres esperas, en R2, R3 y R4.

### Puntos del código

- Cada punto está entre los comentarios "Punto N, inicio" y "Punto N, fin". Al completarlo se
  borra la marca COMPLETAR ACT-05. verificar.sh la busca. El saldo es lo que prueba que funciona.
- Después de editar hay que ejecutar `bash bin/compilar.sh consumidor-saldos`.
- Git ignora Procesador.cs. Lo crea preparar.sh desde plantillas/.
- preparar.sh vuelve Procesador.cs a la versión inicial y guarda la del alumno en
  mi-procesador-anterior.txt.

### Inválidos

- En R5 el consumidor se detiene en el primer inválido de la partición que lea antes. Confirma
  lo anterior y no el inválido, así que al reiniciar se detiene en el mismo evento.
- En R6 quedan 3 eventos sin llegar a los 5 de una confirmación. Se confirman al cerrar con
  Ctrl+C. Si el proceso muere de golpe el lag queda en 3.
- Si el consumidor muere entre publicar en pagos-act05-errores y confirmar, el inválido puede
  quedar repetido allí. No ocurrió en las corridas.
