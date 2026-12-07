# ACT-06 Guía del relator, Publicar desde un sistema legado por HTTP

## Resumen

El alumno publica pagos en Kafka desde un sistema que solo sabe hacer llamadas HTTP, a través del HTTP Bridge de Strimzi.
Al terminar debe entender que el formato que elige quien llama al Bridge decide cómo se guarda la clave y, por lo tanto, en qué partición cae el pago.
Con formato text y el particionador murmur2 en el productor .NET, los pagos de una cuenta quedan en la misma partición por los dos caminos y conservan su orden.
El consumidor de saldos de ACT-05 procesa los pagos sin distinguir de dónde vinieron, y los saldos cuadran con la suma de los dos archivos de datos.

## Antes de la clase

- Comprueba que el consumidor de ACT-05 tiene sus dos puntos de `Procesador.cs` completos. `preparar.sh` lo revisa y se detiene si falta alguno.
- Comprueba que Kafka responde en el puerto 32100 y el Bridge en el 32180. `preparar.sh` revisa las dos cosas al inicio.
- Ten a mano `datos/act06-productor.txt` y `datos/act06-legado.txt`. Con ellos se calculan los saldos esperados sin leer Kafka.
- El tiempo de `preparar.sh` no está medido. Compila el productor y el consumidor, así que cuenta con la compilación.
- El recorrido completo de R1 a R6 tomó 17 s dirigido por script. El tiempo de un alumno, que copia los `curl` a mano, no está medido.

## Paso a paso

### Antes de empezar

**Predicción correcta.** `preparar.sh` confirma que Kafka y el Bridge responden y que ACT-05 está completa. Después compila, borra los topics, el grupo y los archivos `mi-*.json` de una corrida anterior y termina con `[OK] ACT-06 en su punto de partida`.

**Salida real.**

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

Las líneas `Se borra` solo aparecen si había algo que borrar. En una primera corrida pueden faltar.

**Qué preguntar al grupo.**
- ¿Por qué el script exige que ACT-05 esté completa antes de empezar esta práctica?
- ¿Qué pasaría con los saldos si `mi-saldos.json` de una corrida anterior siguiera ahí?

### Paso 1. Publicar los pagos del productor .NET

**Predicción correcta.** Cada cuenta cae siempre en la misma partición, porque el productor usa la cuenta como clave y el particionador `murmur2_random`. CTA-1001 va a la partición 1, CTA-1002 a la 0 y CTA-1010 a la 2. Con la semilla 2026 los Id y los montos son los de `datos/act06-productor.txt`.

**Salida real.**

```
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

Las particiones y los offsets coinciden en todas las corridas, porque el topic parte vacío y el particionador es fijo. Si un alumno ve otras particiones, revisa que no cambió el particionador de `mi-productor.json`.

**Qué preguntar al grupo.**
- ¿Qué ajuste de `mi-productor.json` decide la partición de cada pago?
- ¿Para qué sirve la `Semilla` en esta práctica?

### Paso 2. Publicar un pago de prueba por HTTP en formato text

**Predicción correcta.** El Bridge responde con la partición y el offset del pago. En formato text la clave es el texto `CTA-1001`, igual que en el productor .NET, y el Bridge usa el mismo particionador que Java. Por eso CTA-1001 cae en la partición 1, la misma del paso 1, con offset 0 porque el topic de prueba es nuevo.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-prueba --partitions 3 --replication-factor 1
Created topic pagos-act06-prueba.
$ curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.text.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
{"offsets":[{"partition":1,"offset":0}]}
```

La partición 1 es la esperada en todas las corridas. El offset sube si el alumno repite la llamada.

**Qué preguntar al grupo.**
- ¿Qué parte de la llamada dice el formato y qué parte dice el topic?
- ¿Por qué las comillas del pago llevan una barra antes?
- ¿Cómo sabes que el pago llegó, si el Bridge puede responder 200 con un error adentro?

### Paso 3. Comparar con el formato json

**Predicción correcta.** En formato json el Bridge guarda la clave como un texto JSON, con comillas, es decir `"CTA-1001"`. Esa clave es otra cadena de bytes, así que el particionador la manda a otra partición. El valor también queda envuelto en comillas y con barras.

La partición esperada en cada formato es fija, porque depende solo de la clave.
- Formato text, paso 2. Partición 1. En la primera lectura el alumno escribe `--partition 1`.
- Formato json, este paso. Partición 2. En la segunda lectura el alumno escribe `--partition 2`.

**Salida real.**

```
$ curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.json.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
{"offsets":[{"partition":2,"offset":0}]}
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition 1 --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
Partition:1	CTA-1001	{"id":"a0600000-0000-4000-8000-000000000099","cuenta":"CTA-1001","monto":1000.00,"moneda":"COP","fecha":"2026-11-27T13:00:00-05:00"}
Processed a total of 1 messages
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition 2 --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
Partition:2	"CTA-1001"	"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"
Processed a total of 1 messages
```

Entre la partición, la clave y el valor hay tabulaciones. Si el alumno ve otra partición en la respuesta del Bridge, debe usar la que vio, pero conviene revisar con él que copió el `curl` completo.

**Qué preguntar al grupo.**
- ¿Qué diferencia hay entre las dos claves, carácter por carácter?
- Si el legado usara el formato json, ¿qué pasaría con el orden de los pagos de CTA-1001 entre el productor .NET y el legado?
- ¿Avisó el Bridge que algo era distinto entre las dos llamadas?

### Paso 4. Publicar desde el sistema legado

**Predicción correcta.** El legado publica en formato text, así que cada cuenta cae en la misma partición que en el paso 1. Los pagos del legado quedan a continuación de los del productor .NET, con offsets 3 y 4 en cada partición.

**Salida real.**

```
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

Las particiones y los offsets coinciden en todas las corridas si el productor publicó una sola vez antes.

**Qué preguntar al grupo.**
- ¿Por qué `legado.sh` mira el cuerpo de la respuesta y no solo el código HTTP?
- ¿Qué tiene en común la llamada del legado con la que hiciste a mano en el paso 2?

### Paso 5. Leer el topic con la CLI

**Predicción correcta.** Se leen 15 eventos, 9 del productor .NET y 6 del legado. Dentro de cada partición van primero los del productor y después los del legado, en el orden en que llegaron. Cada pago del legado tiene su cuenta como clave, sin comillas.

**Salida real.**

```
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

El orden de las particiones en la salida puede cambiar de una corrida a otra. Lo que debe coincidir es el orden dentro de cada partición, los offsets de 0 a 4 y que la clave de cada evento sea la cuenta del pago. Los pagos del legado se reconocen por el Id que empieza con `a0600000`. Las fechas de los pagos del productor .NET muestran el momento de la corrida y cambian siempre.

**Qué preguntar al grupo.**
- ¿Por qué puedes repetir esta lectura y volver a ver los 15 eventos?
- ¿Hay algún pago de CTA-1001 fuera de la partición 1?

### Paso 6. Procesar con el consumidor .NET

**Predicción correcta.** El consumidor aplica los 15 pagos, cinco por cuenta, y confirma cada 5 eventos. En el RECORRIDO son tres confirmaciones, una por partición, con offset 5. Al detenerlo con Ctrl+C entrega las particiones y el grupo queda sin miembros y con lag 0. Los saldos de `mi-saldos.json` coinciden con la suma de los dos archivos de datos.

**Salida real.**

```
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
$ { awk '{print $2, $3}' datos/act06-productor.txt; awk -F'"' '{print $8, substr($11,2)+0}' datos/act06-legado.txt; } | awk '{s[$1]+=$2} END {for (c in s) printf "%s %.2f\n", c, s[c]}' | sort
CTA-1001 189734.09
CTA-1002 238131.28
CTA-1010 254538.90
```

El orden en que el consumidor recorre las particiones puede cambiar de una corrida a otra. Lo que debe coincidir son los saldos finales, CTA-1001 189734.09, CTA-1002 238131.28 y CTA-1010 254538.90, y el lag 0 en las tres particiones. Los saldos no cambian entre corridas porque la semilla fija los montos del productor.

**Qué preguntar al grupo.**
- ¿Cómo sabe el consumidor si un pago vino del productor .NET o del legado?
- ¿Por qué el lag queda en 0 con una confirmación cada 5 eventos?
- ¿Qué pasaría con los saldos si el legado se ejecutara dos veces?

## Errores típicos

**El `curl` tarda unos 5 s y responde con `error_code`.**
- Síntoma. En el paso 2 o 3 la respuesta trae `error_code` en vez de `offsets`.
- Causa. El topic `pagos-act06-prueba` no existe o el nombre está mal escrito. El Bridge responde 200 con el error en el cuerpo, a los 5 s, y no crea el topic.
- Solución. Crear el topic y repetir la llamada.

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-prueba --partitions 3 --replication-factor 1
```

**El Bridge rechaza la llamada con 400 o 422.**
- Síntoma. La respuesta habla de un formato no soportado, de un cuerpo que no se puede leer o de que el valor debe ser un texto.
- Causa. El `curl` quedó cortado al copiarlo, el `Content-Type` está mal escrito o el valor perdió sus comillas y barras.
- Solución. Copiar el comando entero de la guía, en una sola línea.

**La lectura del paso 3 no muestra ningún pago.**
- Síntoma. La lectura espera unos 20 s, muestra una línea `ERROR` con `org.apache.kafka.common.errors.TimeoutException` y termina con `Processed a total of 0 messages`.
- Causa. El alumno puso una partición que no corresponde, o leyó en la primera lectura la partición del formato json.
- Solución. Usar en la primera lectura la partición de la respuesta del paso 2, que es la 1, y en la segunda la de la respuesta del paso 3, que es la 2. Si dejó los signos `<` y `>`, el comando falla antes de llegar a Kafka con `bash: partición: No such file or directory`. Hay que borrarlos.

**Las cuentas no caen en la misma partición por los dos caminos.**
- Síntoma. `verificar.sh` dice que una cuenta está en una partición por .NET y en otra por HTTP.
- Causa. El alumno cambió el particionador de `mi-productor.json`. El particionador por defecto de .NET no es el mismo que usan el Bridge y la CLI. También pasa si el legado publicó con formato json.
- Solución. Ejecutar `preparar.sh`, copiar de nuevo las plantillas sin cambiarlas y repetir desde el paso 1.

**El productor o el legado se ejecutaron dos veces.**
- Síntoma. `verificar.sh` dice que el topic tiene más pagos del productor o del legado que los del archivo. Los saldos no cambian, porque el consumidor salta los pagos con un Id ya aplicado.
- Causa. Se repitió el paso 1 o el paso 4.
- Solución. Ejecutar `preparar.sh` y empezar de nuevo.

```
bash practicas/ACT-06-legado-por-http/preparar.sh
```

**La segunda lectura del paso 5 no muestra eventos.**
- Síntoma. Al repetir la lectura no aparece nada.
- Causa. Se quitó `--command-property enable.auto.commit=false`. El grupo `lectura-act06` confirmó sus offsets y `--from-beginning` no aplica a un grupo con offsets confirmados.
- Solución. Copiar el comando completo de la guía. Si ya confirmó, `preparar.sh` borra el grupo.

**El grupo sigue con un consumidor conectado.**
- Síntoma. `verificar.sh` o `preparar.sh` dicen que el grupo `saldos-act06` tiene un consumidor conectado.
- Causa. El consumidor sigue abierto en la Ventana 2, o se cerró de golpe al cerrar la ventana. Un consumidor que muere así sigue en el grupo lo que dura `session.timeout.ms`, 10 s en la plantilla.
- Solución. Detenerlo con Ctrl+C en la Ventana 2. Si se cerró de golpe, esperar unos 10 s y repetir.

**Los saldos no cuadran.**
- Síntoma. `verificar.sh` muestra una diferencia en el saldo de una cuenta.
- Causa. Quedó un libro de saldos de otra corrida o el consumidor no leyó todo.
- Solución. Lo más simple es `preparar.sh` y empezar de nuevo. Si el alumno prefiere reposicionar el grupo, el consumidor debe estar detenido. Con el grupo activo el reposicionamiento se rechaza y el comando igual termina con código 0, así que hay que leer la salida.

**Kafka o el Bridge no responden.**
- Síntoma. `preparar.sh` termina con `[ERROR] Kafka no responde` o `[ERROR] El Bridge no responde`.
- Causa. El clúster no está arriba, o Docker Desktop se reinició y cambió el contexto de kubectl.
- Solución. Ejecutar `bash bin/levantar.sh` desde la raíz del repo y repetir `preparar.sh`.

**ACT-05 está incompleta.**
- Síntoma. `preparar.sh` dice que al consumidor de ACT-05 le falta completar un punto de `Procesador.cs`.
- Solución. Ejecutar el `restaurar.sh` de ACT-05 y después repetir el `preparar.sh` de ACT-06.

```
bash practicas/ACT-05-fallas-sin-perder-pagos/restaurar.sh
```

**Errores de la CLI.**
- Si alguien usa los scripts de `tools/` directamente, fallan cuando la ruta tiene espacios. Siempre se usan los de `cli/`.
- Si alguien copia de internet un comando con `--property`, la CLI 4.2.1 lo da por obsoleto. Se usa `--formatter-property`, como en la guía.

**Ctrl+C en Git Bash.**
- Ctrl+C detiene el proceso que está en primer plano. En el paso 6 es la forma correcta de detener el consumidor, y el consumidor imprime `[OK] Consumidor cerrado`.

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Partición de cada cuenta con el productor .NET | | CTA-1001 en la 1, CTA-1002 en la 0 y CTA-1010 en la 2. Los tres pagos de cada cuenta en la misma partición |
| 2. Respuesta del Bridge y partición de CTA-1001 en formato text | | `{"offsets":[{"partition":1,"offset":0}]}`. Partición 1, la misma del paso 1 |
| 3. Partición de CTA-1001 en formato json | | Partición 2, distinta de la del formato text |
| 3. Clave guardada en cada formato | | En text `CTA-1001`. En json `"CTA-1001"`, con comillas |
| 4. Partición de cada cuenta enviada por el legado | | La misma del paso 1, con offsets 3 y 4 |
| 5. Eventos leídos y orden dentro de cada partición | | 15 eventos. En cada partición, offsets 0 a 2 del productor .NET y 3 y 4 del legado. El orden entre particiones puede variar |
| 6. Pagos aplicados y confirmaciones | | 15 pagos aplicados. En el RECORRIDO, tres confirmaciones con offset 5. El orden de las particiones puede variar |
| 6. Lag del grupo saldos-act06 | | 0 en las tres particiones, con CURRENT-OFFSET 5 |

**Partición de cada cuenta**

| Cuenta | Productor .NET, paso 1 | Legado por HTTP, paso 4 |
|---|---|---|
| CTA-1001 | 1 | 1 |
| CTA-1002 | 0 | 0 |
| CTA-1010 | 2 | 2 |

**Saldos al final, paso 6**

| Cuenta | Saldo en mi-saldos.json | Suma de los dos archivos de datos |
|---|---|---|
| CTA-1001 | 189734.09 | 189734.09 |
| CTA-1002 | 238131.28 | 238131.28 |
| CTA-1010 | 254538.90 | 254538.90 |

Estos valores son iguales en todas las corridas, porque la semilla fija los pagos del productor y los del legado vienen del archivo.

**Llamadas HTTP utilizadas.** Las dos llamadas `curl` de los pasos 2 y 3, que solo cambian en el `Content-Type`. La respuesta del formato text trae la partición 1 y la del formato json la partición 2, ambas con offset 0.

**Salidas de la CLI y del consumidor.** Las del paso a paso de esta guía. Deben coincidir las particiones, los offsets, las claves y los saldos. Pueden cambiar el orden de las particiones y las fechas de los pagos del productor .NET.

**Preguntas**

1. ¿Qué diferencia viste entre el formato text y el formato json en la clave, en el valor y en la partición? ¿Qué le pasaría al orden de los pagos de una cuenta si el legado usara el formato json?
   En text la clave es `CTA-1001` y el valor es el JSON del pago tal cual. En json la clave es `"CTA-1001"`, con comillas, y el valor queda dentro de comillas y con barras. La partición pasa de la 1 a la 2. Si el legado usara json, los pagos de CTA-1001 del legado quedarían en una partición distinta de los del productor .NET. Kafka solo garantiza el orden dentro de una partición, así que se perdería el orden de los pagos de la cuenta. El Bridge responde 200 en los dos casos, nada avisa del error.
2. ¿Por qué el productor .NET y el legado por HTTP dejan los pagos de una misma cuenta en la misma partición? Apóyate en la configuración de `mi-productor.json` y en las salidas de los pasos 1 y 4.
   Los dos usan la cuenta como clave, con los mismos bytes, y el mismo algoritmo de partición. `mi-productor.json` fija `partitioner` en `murmur2_random`, que es el de Java, el mismo que usa el Bridge. El legado publica en formato text, así que la clave llega sin comillas. Las salidas de los pasos 1 y 4 muestran la misma partición para cada cuenta.
3. Explica en pocas líneas el recorrido de un pago del legado, desde la línea de `datos/act06-legado.txt` hasta el saldo en `mi-saldos.json`, nombrando el Bridge, el topic y el consumidor.
   `legado.sh` lee la línea, separa la clave del JSON del pago y hace un POST al HTTP Bridge en formato text. El Bridge publica el pago en el topic `pagos-act06`, en la partición que le toca a la cuenta, y responde con la partición y el offset. El consumidor de saldos, del grupo `saldos-act06`, lee el pago, suma el monto al saldo de la cuenta en `mi-saldos.json` y confirma el offset cada 5 eventos.

## Criterio de logro

**Entregable.** Llamadas HTTP utilizadas, salidas de la CLI y del consumidor y una explicación breve del recorrido.

**Criterio de logro.** Los pagos publicados por HTTP llegan al topic con su clave y el consumidor .NET los procesa.

Para comprobarlo, el alumno ejecuta `verificar.sh` en la Ventana 1. No cambia nada y se puede repetir. Revisa los topics, las claves del pago de prueba en los dos formatos, los 9 pagos del productor y los 6 del legado, la partición de cada cuenta por los dos caminos, los saldos, el topic de errores vacío y el grupo sin miembros y con lag 0. La práctica está lograda cuando la última línea dice `[OK] ACT-06 completa`.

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
```

Si algo falta, cada `[ERROR]` trae una línea `Pista`. Cuando la pista nombra R1 a R6 se refiere a los pasos 1 a 6 de la guía del alumno.

## Si el grupo se atrasa

- Los pasos 2 y 3 se pueden mostrar en pantalla. Lo importante es que vean las dos respuestas del Bridge y las dos lecturas con la clave sin comillas y con comillas. Muestra el `curl` y la salida del paso 3 de esta guía.
- El paso 5 también se puede mostrar en pantalla. La comprobación de las claves la repite `verificar.sh`.
- Los pasos 1, 4 y 6 conviene que los haga cada alumno, porque son la evidencia del criterio de logro.
- Si un alumno no alcanza a terminar, o su estado quedó mezclado, usa `restaurar.sh`.

```
bash practicas/ACT-06-legado-por-http/restaurar.sh
```

El script ejecuta primero `preparar.sh`, que borra los topics `pagos-act06`, `pagos-act06-errores` y `pagos-act06-prueba`, los grupos `saldos-act06` y `lectura-act06` y los archivos `mi-*.json`. Después copia las plantillas, crea los topics, publica los pagos del productor .NET, envía el pago de prueba en los dos formatos, ejecuta el legado y arranca el consumidor hasta que el grupo llega a lag 0. Ese consumidor confirma de a uno. Al final lo detiene, espera que el grupo quede sin miembros y termina con `[OK] ACT-06 restaurada en su estado final`. Necesita el consumidor de ACT-05 completo. Si se detiene por eso, ejecuta antes el `restaurar.sh` de ACT-05. Avisa al alumno que pierde lo que hizo en ACT-06. Después puede completar la bitácora con los comandos de la Ventana 1 de los pasos 5 y 6.
