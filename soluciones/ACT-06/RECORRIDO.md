# ACT-06 · Recorrido verificado

Material del instructor. Cada bloque es la salida real de una corrida hecha el 29 de
noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1, Strimzi 1.2.0, .NET 10 y
Confluent.Kafka 2.16. Los comandos se escriben desde la raíz del repo.

El consumidor corrió en su propia terminal, un proceso aparte cuya salida se muestra entre
`----- terminal` y `----- fin terminal`. "Ctrl+C" se envió como SIGINT. La línea
`<<< t=... >>>` marca los segundos desde R1. Las líneas entre paréntesis son anotaciones
del registro. No se quitó ninguna línea.

## Punto de partida

```
$ bash practicas/ACT-06-legado-por-http/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[OK] El Bridge responde en http://127.0.0.1:32180
[OK] El consumidor de ACT-05 tiene sus dos puntos completos
[INFO] Compilando las aplicaciones
[OK] productor compilado en apps/productor
[OK] consumidor-saldos compilado en apps/consumidor-saldos
[INFO] Se borra el grupo saldos-act06 y sus offsets
[INFO] Se borra el topic pagos-act06 y sus eventos
[INFO] Se borra el topic pagos-act06-errores y sus eventos
[INFO] Se borra el topic pagos-act06-prueba y sus eventos
[INFO] Se borra practicas/ACT-06-legado-por-http/mi-consumidor.json
[INFO] Se borra practicas/ACT-06-legado-por-http/mi-productor.json
[INFO] Se borra practicas/ACT-06-legado-por-http/mi-saldos.json
[OK] ACT-06 en su punto de partida. No existen los topics y grupos de la práctica ni los archivos mi-*.json
```

## Recorrido R1 a R6

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06 --partitions 3 --replication-factor 1
Created topic pagos-act06.
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-errores --partitions 3 --replication-factor 1
Created topic pagos-act06-errores.
$ cp practicas/ACT-06-legado-por-http/plantillas/productor.json practicas/ACT-06-legado-por-http/mi-productor.json
$ cp practicas/ACT-06-legado-por-http/plantillas/consumidor.json practicas/ACT-06-legado-por-http/mi-consumidor.json
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-06-legado-por-http/mi-productor.json
[INFO] Publicando 9 pagos en el topic pagos-act06 por 127.0.0.1:32100
[INFO] Id y montos fijados con la semilla 2026
[OK] Entregado cuenta=CTA-1001 partición=1 offset=0
[OK] Entregado cuenta=CTA-1002 partición=0 offset=0
[OK] Entregado cuenta=CTA-1010 partición=2 offset=0
[OK] Entregado cuenta=CTA-1001 partición=1 offset=1
[OK] Entregado cuenta=CTA-1002 partición=0 offset=1
[OK] Entregado cuenta=CTA-1010 partición=2 offset=1
[OK] Entregado cuenta=CTA-1001 partición=1 offset=2
[OK] Entregado cuenta=CTA-1002 partición=0 offset=2
[OK] Entregado cuenta=CTA-1010 partición=2 offset=2
[OK] 9 pagos entregados
```

### R2

```

<<< t=2 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-prueba --partitions 3 --replication-factor 1
Created topic pagos-act06-prueba.
$ curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.text.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
{"offsets":[{"partition":1,"offset":0}]}
```

### R3

```

<<< t=3 s >>>
$ curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.json.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
{"offsets":[{"partition":2,"offset":0}]}
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition 1 --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
Partition:1	CTA-1001	{"id":"a0600000-0000-4000-8000-000000000099","cuenta":"CTA-1001","monto":1000.00,"moneda":"COP","fecha":"2026-11-27T13:00:00-05:00"}
Processed a total of 1 messages
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition 2 --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
Partition:2	"CTA-1001"	"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"
Processed a total of 1 messages
```

### R4

```

<<< t=6 s >>>
$ head -2 datos/act06-legado.txt
CTA-1001|{"id":"a0600000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":25000.00,"moneda":"COP","fecha":"2026-11-27T14:01:00-05:00"}
CTA-1002|{"id":"a0600000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":83000.00,"moneda":"COP","fecha":"2026-11-27T14:02:00-05:00"}
$ bash practicas/ACT-06-legado-por-http/legado.sh pagos-act06
[OK] CTA-1001 partición=1 offset=3
[OK] CTA-1002 partición=0 offset=3
[OK] CTA-1010 partición=2 offset=3
[OK] CTA-1001 partición=1 offset=4
[OK] CTA-1002 partición=0 offset=4
[OK] CTA-1010 partición=2 offset=4
[OK] 6 pagos publicados en pagos-act06 por http://127.0.0.1:32180
```

### R5

```

<<< t=6 s >>>
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06 --group lectura-act06 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 15 --timeout-ms 20000
Partition:1	Offset:0	CTA-1001	{"id":"7d649d8b-8a6d-4e86-8e62-136384f56c11","cuenta":"CTA-1001","monto":25497.21,"moneda":"COP","fecha":"2026-11-29T17:12:48.590798+00:00"}
Partition:1	Offset:1	CTA-1001	{"id":"a5daafaf-f00d-4ca3-a6d7-e4e3b59592f6","cuenta":"CTA-1001","monto":31347.59,"moneda":"COP","fecha":"2026-11-29T17:12:48.680876+00:00"}
Partition:1	Offset:2	CTA-1001	{"id":"2b7fde34-ed06-4256-aec1-8cf48b71ab1a","cuenta":"CTA-1001","monto":46889.29,"moneda":"COP","fecha":"2026-11-29T17:12:48.709177+00:00"}
Partition:1	Offset:3	CTA-1001	{"id":"a0600000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":25000.00,"moneda":"COP","fecha":"2026-11-27T14:01:00-05:00"}
Partition:1	Offset:4	CTA-1001	{"id":"a0600000-0000-4000-8000-000000000004","cuenta":"CTA-1001","monto":61000.00,"moneda":"COP","fecha":"2026-11-27T14:04:00-05:00"}
Partition:2	Offset:0	CTA-1010	{"id":"4fdfe1dd-c2db-4961-9f7c-ab58ac4d69b1","cuenta":"CTA-1010","monto":39475.61,"moneda":"COP","fecha":"2026-11-29T17:12:48.670769+00:00"}
Partition:2	Offset:1	CTA-1010	{"id":"e192d21d-f0cf-423c-b4eb-7d3569e71862","cuenta":"CTA-1010","monto":49935.34,"moneda":"COP","fecha":"2026-11-29T17:12:48.698449+00:00"}
Partition:2	Offset:2	CTA-1010	{"id":"9f495a30-e417-4f3c-a12f-af4d2979d11b","cuenta":"CTA-1010","monto":23127.95,"moneda":"COP","fecha":"2026-11-29T17:12:48.727184+00:00"}
Partition:2	Offset:3	CTA-1010	{"id":"a0600000-0000-4000-8000-000000000003","cuenta":"CTA-1010","monto":47000.00,"moneda":"COP","fecha":"2026-11-27T14:03:00-05:00"}
Partition:2	Offset:4	CTA-1010	{"id":"a0600000-0000-4000-8000-000000000006","cuenta":"CTA-1010","monto":95000.00,"moneda":"COP","fecha":"2026-11-27T14:06:00-05:00"}
Partition:0	Offset:0	CTA-1002	{"id":"5de58385-ac7d-41c1-87b2-a27b18cd816d","cuenta":"CTA-1002","monto":39083.53,"moneda":"COP","fecha":"2026-11-29T17:12:48.661667+00:00"}
Partition:0	Offset:1	CTA-1002	{"id":"22328a18-c1a9-4383-9e2f-16189a6538c9","cuenta":"CTA-1002","monto":47509.02,"moneda":"COP","fecha":"2026-11-29T17:12:48.6896+00:00"}
Partition:0	Offset:2	CTA-1002	{"id":"1a63c077-9948-40f5-b4d6-060df548feb5","cuenta":"CTA-1002","monto":49538.73,"moneda":"COP","fecha":"2026-11-29T17:12:48.718567+00:00"}
Partition:0	Offset:3	CTA-1002	{"id":"a0600000-0000-4000-8000-000000000002","cuenta":"CTA-1002","monto":83000.00,"moneda":"COP","fecha":"2026-11-27T14:02:00-05:00"}
Partition:0	Offset:4	CTA-1002	{"id":"a0600000-0000-4000-8000-000000000005","cuenta":"CTA-1002","monto":19000.00,"moneda":"COP","fecha":"2026-11-27T14:05:00-05:00"}
Processed a total of 15 messages
```

### R6

```

<<< t=11 s >>>
[saldos] $ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-06-legado-por-http/mi-consumidor.json
[saldos] Ctrl+C
----- terminal saldos -----
[INFO] Leyendo el topic pagos-act06 con el grupo saldos-act06. Pagos ya aplicados en el libro, 0. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=0 id=4fdfe1dd-c2db-4961-9f7c-ab58ac4d69b1 cuenta=CTA-1010 monto=39475.61 saldo=39475.61
[OK] partición=2 offset=1 id=e192d21d-f0cf-423c-b4eb-7d3569e71862 cuenta=CTA-1010 monto=49935.34 saldo=89410.95
[OK] partición=2 offset=2 id=9f495a30-e417-4f3c-a12f-af4d2979d11b cuenta=CTA-1010 monto=23127.95 saldo=112538.90
[OK] partición=2 offset=3 id=a0600000-0000-4000-8000-000000000003 cuenta=CTA-1010 monto=47000.00 saldo=159538.90
[OK] partición=2 offset=4 id=a0600000-0000-4000-8000-000000000006 cuenta=CTA-1010 monto=95000.00 saldo=254538.90
[INFO] Confirmado partición=2 offset=5
[OK] partición=1 offset=0 id=7d649d8b-8a6d-4e86-8e62-136384f56c11 cuenta=CTA-1001 monto=25497.21 saldo=25497.21
[OK] partición=1 offset=1 id=a5daafaf-f00d-4ca3-a6d7-e4e3b59592f6 cuenta=CTA-1001 monto=31347.59 saldo=56844.80
[OK] partición=1 offset=2 id=2b7fde34-ed06-4256-aec1-8cf48b71ab1a cuenta=CTA-1001 monto=46889.29 saldo=103734.09
[OK] partición=1 offset=3 id=a0600000-0000-4000-8000-000000000001 cuenta=CTA-1001 monto=25000.00 saldo=128734.09
[OK] partición=1 offset=4 id=a0600000-0000-4000-8000-000000000004 cuenta=CTA-1001 monto=61000.00 saldo=189734.09
[INFO] Confirmado partición=1 offset=5
[OK] partición=0 offset=0 id=5de58385-ac7d-41c1-87b2-a27b18cd816d cuenta=CTA-1002 monto=39083.53 saldo=39083.53
[OK] partición=0 offset=1 id=22328a18-c1a9-4383-9e2f-16189a6538c9 cuenta=CTA-1002 monto=47509.02 saldo=86592.55
[OK] partición=0 offset=2 id=1a63c077-9948-40f5-b4d6-060df548feb5 cuenta=CTA-1002 monto=49538.73 saldo=136131.28
[OK] partición=0 offset=3 id=a0600000-0000-4000-8000-000000000002 cuenta=CTA-1002 monto=83000.00 saldo=219131.28
[OK] partición=0 offset=4 id=a0600000-0000-4000-8000-000000000005 cuenta=CTA-1002 monto=19000.00 saldo=238131.28
[INFO] Confirmado partición=0 offset=5
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
----- fin terminal saldos -----
$ head -5 practicas/ACT-06-legado-por-http/mi-saldos.json
{
  "saldos": {
    "CTA-1001": 189734.09,
    "CTA-1002": 238131.28,
    "CTA-1010": 254538.90
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act06

Consumer group 'saldos-act06' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act06    pagos-act06     0          5               5               0               -               -               -
saldos-act06    pagos-act06     1          5               5               0               -               -               -
saldos-act06    pagos-act06     2          5               5               0               -               -               -
(lo esperado, sumado por cuenta desde los dos archivos de datos)
$ { awk '{print $2, $3}' datos/act06-productor.txt; awk -F'"' '{print $8, substr($11,2)+0}' datos/act06-legado.txt; } | awk '{s[$1]+=$2} END {for (c in s) printf "%s %.2f\n", c, s[c]}' | sort
CTA-1001 189734.09
CTA-1002 238131.28
CTA-1010 254538.90
```

## Tiempo

R1 a R6 tomó 17 s, dirigido por script. El tiempo de un alumno, que escribe el curl de R2,
no está medido.

## Estado final

```
$ bash practicas/ACT-06-legado-por-http/verificar.sh
[OK] mi-productor.json existe
[OK] mi-consumidor.json existe
[OK] El topic pagos-act06 tiene 3 particiones
[OK] El topic pagos-act06-errores tiene 3 particiones
[OK] El topic pagos-act06-prueba tiene 3 particiones
[OK] En formato text la clave es CTA-1001 y quedó en la partición 1
[OK] En formato json la clave es "CTA-1001", con comillas, y quedó en la partición 2
[OK] El topic pagos-act06 tiene los 9 pagos del productor .NET, los de act06-productor.txt
[OK] El topic pagos-act06 tiene los 6 pagos de act06-legado.txt, tal como están en el archivo
[OK] CTA-1001 está solo en la partición 1, por .NET y por HTTP
[OK] CTA-1002 está solo en la partición 0, por .NET y por HTTP
[OK] CTA-1010 está solo en la partición 2, por .NET y por HTTP
[OK] CTA-1001 tiene el saldo esperado, 189734.09
[OK] CTA-1002 tiene el saldo esperado, 238131.28
[OK] CTA-1010 tiene el saldo esperado, 254538.90
[OK] Los 15 pagos están aplicados una sola vez
[OK] pagos-act06-errores está vacío, ningún pago se rechazó
[OK] El grupo saldos-act06 no tiene consumidores conectados
[OK] El grupo saldos-act06 confirmó los 15 pagos (lag 0)

[OK] ACT-06 completa
exit=0
```

## Notas para la guía del instructor

### Antes de empezar

- El consumidor es el de ACT-05 con sus dos puntos completos. preparar.sh lo comprueba y, si
  falta alguno, pide ejecutar `bash practicas/ACT-05-fallas-sin-perder-pagos/restaurar.sh`.

### Los dos formatos

| | text (R2) | json (R3) |
|---|---|---|
| Clave en Kafka | CTA-1001 | "CTA-1001", con comillas |
| Partición | 1 | 2 |
| Valor en Kafka | el JSON del pago | el JSON del pago, dentro de comillas y con barras |

- El Bridge responde 200 en los dos casos. Nada avisa al sistema legado que eligió mal.
- En formato json, CTA-1001 pasa de la partición 1 a la 2, CTA-1010 de la 2 a la 1 y
  CTA-1002 de la 0 a la 2.
- En formato text el valor es un texto, así que las comillas del pago van con una barra
  antes. Un objeto JSON sin comillas alrededor se rechaza con 422, "Because the embedded
  format is 'text', the value must be a string".

### Lo que responde el Bridge

| Caso | Respuesta |
|---|---|
| Topic que no existe | 200 con error_code 404 adentro, después de 5 s. El topic no se crea |
| Nombre de topic inválido | 200 con error_code 500 adentro. Por eso legado.sh mira el cuerpo |
| Content-Type application/json | 400, "The format of the request body is not supported" |
| Cuerpo que no es JSON | 400, "The request body can't be decoded" |

- Si el alumno escribe mal el topic en R2, o no crea antes pagos-act06-prueba, el curl muestra
  el error a los 5 s. El tiempo es max.block.ms del productor del Bridge, en
  infra/bridge/kafka-bridge.yaml.
- En R4, legado.sh distingue los dos casos. Si el Bridge no contesta dice "El Bridge no
  responde". Si contesta con un error dice "El Bridge responde con error" y muestra el código
  y el mensaje del cuerpo.

### Saldos

- La plantilla del productor lleva Semilla en 2026. Los Id y montos salen iguales en cada
  corrida y están en datos/act06-productor.txt. Los 6 del legado están en
  datos/act06-legado.txt. Los saldos finales son siempre CTA-1001 189734.09, CTA-1002
  238131.28 y CTA-1010 254538.90.
- Sin Semilla, o con otra, verificar.sh lo marca porque los pagos no coinciden con el archivo.
- Si el productor se ejecuta dos veces, los pagos repetidos llevan el mismo Id y el consumidor
  los salta. verificar.sh pide empezar de nuevo, porque el topic tiene 18 eventos del productor.
- Los 15 pagos son tres confirmaciones de 5. El lag queda en 0 aunque el proceso muera de
  golpe al final.
- Si legado.sh se ejecuta dos veces, los pagos repetidos se saltan por su Id y los saldos no
  cambian. verificar.sh pide empezar de nuevo, porque el topic tiene 12 eventos del legado.
