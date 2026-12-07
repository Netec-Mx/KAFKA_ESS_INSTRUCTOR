# ACT-03 Guía del relator, Conectar un productor C#/.NET con un consumidor C#/.NET

## Resumen

El alumno completa la configuración de un productor y un consumidor .NET, publica pagos con la cuenta como clave y los procesa desde .NET.
Al terminar debe poder explicar cada propiedad de `ProducerConfig` que revisó, en especial que `acks` sin fijar vale all y que la idempotencia exige ese valor.
Debe entender que el particionador por defecto de .NET no reparte las claves igual que la CLI o el HTTP Bridge, y que `murmur2_random` corrige esa diferencia.
Por último debe leer en el describe del grupo que el consumidor confirmó todo y quedó con lag en cero.

## Antes de la clase

- Kafka debe responder en `127.0.0.1:32100`. Si no responde, `preparar.sh` lo dice y pide ejecutar `bash bin/levantar.sh` desde la raíz del repo.
- El SDK de .NET 10 debe estar instalado. `preparar.sh` compila el productor y el consumidor en `apps/`.
- Ejecuta tú mismo `preparar.sh` una vez antes de la clase y confirma que termina en `[OK] ACT-03 en su punto de partida`.
- El tiempo que tarda `preparar.sh` no está medido. Incluye la compilación de las dos aplicaciones.
- El RECORRIDO completo, de R1 a R9 y dirigido por script, tomó 24 s. El tiempo de un alumno que edita los archivos y lee cada salida no está medido.
- Ten a mano `soluciones/ACT-03/valores-efectivos.cs` si vas a hacer la demostración opcional del paso 8.

## Paso a paso

### Antes de empezar

**Predicción correcta.** `preparar.sh` comprueba que Kafka responde, compila las aplicaciones y borra los topics `pagos-act03` y `pagos-act03-acks`, los grupos `procesador-pagos` y `lectura-act03` y los archivos `mi-productor.json` y `mi-consumidor.json`. Solo imprime una línea `Se borra` por cada cosa que existía.

**Salida real.**

```
$ bash practicas/ACT-03-productor-y-consumidor/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Compilando las aplicaciones
[OK] productor compilado en apps/productor
[OK] consumidor compilado en apps/consumidor
[INFO] Se borra el grupo procesador-pagos y sus offsets
[INFO] Se borra el topic pagos-act03 y sus eventos
[INFO] Se borra practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
[INFO] Se borra practicas/ACT-03-productor-y-consumidor/mi-productor.json
[OK] ACT-03 en su punto de partida. No existen los topics pagos-act03 y pagos-act03-acks, los grupos procesador-pagos y lectura-act03 ni los archivos mi-*.json
```

Las líneas `[INFO] Se borra` cambian según lo que dejó la corrida anterior. En una primera corrida no aparece ninguna. Lo que debe coincidir es la última línea.

**Qué preguntar al grupo.**
- ¿Por qué conviene partir de un topic y un grupo vacíos antes de comparar particiones y offsets?
- Si un consumidor de una corrida anterior sigue conectado al grupo, ¿qué crees que hará el script?

### Paso 1. Crear el topic y copiar las plantillas

**Predicción correcta.** En `productor.json` faltan `bootstrap.servers` y `partitioner`. En `consumidor.json` faltan `bootstrap.servers` y `group.id`. Sin la dirección del broker ningún cliente sabe a dónde conectarse, y sin `group.id` el consumidor no puede unirse a un grupo ni confirmar offsets. El productor ya trae `enable.idempotence` en true y no trae `acks`.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
Created topic pagos-act03.
$ cat practicas/ACT-03-productor-y-consumidor/mi-productor.json
{
  "Kafka": {
    "bootstrap.servers": "COMPLETAR",
    "enable.idempotence": "true",
    "partitioner": "COMPLETAR",
    "message.timeout.ms": "30000"
  },
$ cat practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
{
  "Kafka": {
    "bootstrap.servers": "COMPLETAR",
    "group.id": "COMPLETAR",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": "true"
  },
```

El alumno abre los archivos en el editor. El `cat` es solo como quedó registrado en el RECORRIDO.

**Qué preguntar al grupo.**
- ¿Qué propiedad de garantía de entrega ves en el productor y cuál falta?
- ¿Qué pasaría si dos alumnos usaran el mismo `group.id` sobre el mismo topic?

### Paso 2. Ejecutar el productor sin completar

**Predicción correcta.** El productor no se conecta. La aplicación revisa la configuración antes de construir el cliente, lista cada valor `COMPLETAR` y termina con código 2.

**Salida real.**

```
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
[ERROR] Falta completar Kafka:bootstrap.servers
[ERROR] Falta completar Kafka:partitioner
(código de salida 2)
```

**Qué preguntar al grupo.**
- ¿Las dos líneas coinciden con lo que anotaste en el paso 1?
- ¿Por qué es mejor que la aplicación falle aquí y no al primer envío?

### Paso 3. Completar la configuración y publicar

**Predicción correcta.** Con `partitioner` vacío el cliente usa su particionador por defecto, `consistent_random`, que calcula la partición con CRC32. Todos los pagos de una cuenta quedan juntos en una partición, pero no necesariamente en la que elegiría Java. En la corrida registrada `CTA-1001` cae en la 2, `CTA-1002` y `CTA-1010` en la 0, y la partición 1 queda vacía. El archivo no fija `acks`, así que el cliente aplica all. La idempotencia sí la fija el archivo. En el código, la línea es `new ProducerConfig(ConfiguracionKafka.Propiedades(configuracion))` en `src/Pagos.Productor/Program.cs`.

**Salida real.**

```
(mi-productor.json después de editarlo)
{
  "Kafka": {
    "bootstrap.servers": "127.0.0.1:32100",
    "enable.idempotence": "true",
    "partitioner": "",
    "message.timeout.ms": "30000"
  },
(mi-consumidor.json después de editarlo)
{
  "Kafka": {
    "bootstrap.servers": "127.0.0.1:32100",
    "group.id": "procesador-pagos",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": "true"
  },
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
[INFO] Publicando 9 pagos en el topic pagos-act03 por 127.0.0.1:32100
[OK] Entregado cuenta=CTA-1001 partición=2 offset=0
[OK] Entregado cuenta=CTA-1002 partición=0 offset=0
[OK] Entregado cuenta=CTA-1010 partición=0 offset=1
[OK] Entregado cuenta=CTA-1001 partición=2 offset=1
[OK] Entregado cuenta=CTA-1002 partición=0 offset=2
[OK] Entregado cuenta=CTA-1010 partición=0 offset=3
[OK] Entregado cuenta=CTA-1001 partición=2 offset=2
[OK] Entregado cuenta=CTA-1002 partición=0 offset=4
[OK] Entregado cuenta=CTA-1010 partición=0 offset=5
[OK] 9 pagos entregados
(código de salida 0)
```

La partición de cada cuenta depende solo de la clave y del número de particiones, así que debe salir igual en todos los equipos. Los montos y los id de los pagos salen al azar y cambian en cada corrida.

**Qué preguntar al grupo.**
- ¿Cuántas particiones recibieron pagos y por qué una quedó vacía si hay tres cuentas?
- ¿Qué valores de garantía de entrega fija tu archivo y cuáles quedan en el valor del cliente?
- ¿Los pagos de una misma cuenta quedaron con offsets seguidos dentro de su partición?

### Paso 4. Comparar con la partición que elige la CLI

**Predicción correcta.** El productor de consola usa el particionador de Java, murmur2, y deja el pago de `CTA-1001` en la partición 1. El productor .NET había puesto esa cuenta en la 2, así que ahora `CTA-1001` queda repartida en dos particiones y pierde su orden. El grupo `lectura-act03` lee sin confirmar offsets.

**Salida real.**

```
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --group lectura-act03 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 10
Partition:2	Offset:0	CTA-1001	{"id":"cb131c78-1b53-4c17-bb90-f7e325f27924","cuenta":"CTA-1001","monto":7053.45,"moneda":"COP","fecha":"2026-11-28T23:29:22.152319+00:00"}
Partition:2	Offset:1	CTA-1001	{"id":"099d1c82-8e4e-47d4-983f-c46e781c10af","cuenta":"CTA-1001","monto":382.21,"moneda":"COP","fecha":"2026-11-28T23:29:22.228482+00:00"}
Partition:2	Offset:2	CTA-1001	{"id":"1e9da4a5-2552-4ff8-8d44-970563fdd53e","cuenta":"CTA-1001","monto":8913.74,"moneda":"COP","fecha":"2026-11-28T23:29:22.250875+00:00"}
Partition:1	Offset:0	CTA-1001	{"id":"a0300000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":10000.00,"moneda":"COP","fecha":"2026-11-27T10:00:00-05:00"}
Processed a total of 10 messages
```

Se omitieron las seis líneas de la partición 0. El productor de consola no imprime nada cuando todo sale bien. El orden en que el consumidor muestra las particiones puede variar. Lo que debe coincidir es que el pago de monto `10000.00` queda en la partición 1 con offset 0 y los otros tres de `CTA-1001` en la 2. `CTA-1002` cae en la 0 con los dos particionadores, por casualidad, y por eso la comparación se hace con `CTA-1001`.

**Qué preguntar al grupo.**
- Si una parte de los pagos de `CTA-1001` llega por .NET y otra por el HTTP Bridge, ¿un consumidor los verá en el orden en que se publicaron?
- ¿Por qué `CTA-1002` no sirve para ver la diferencia?

### Paso 5. Configurar murmur2_random y publicar de nuevo

**Predicción correcta.** Con `murmur2_random` el productor .NET calcula la partición igual que Java. `CTA-1001` cae en la 1, `CTA-1002` en la 0 y `CTA-1010` en la 2. Las tres particiones reciben pagos y cada cuenta coincide con la CLI.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --delete --topic pagos-act03
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
Created topic pagos-act03.
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
[INFO] Publicando 9 pagos en el topic pagos-act03 por 127.0.0.1:32100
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
(código de salida 0)
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --group lectura-act03 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 9
Partition:2	Offset:0	CTA-1010	{"id":"86db24b2-ddd5-410a-ab57-ccf0d53fff40","cuenta":"CTA-1010","monto":28839.88,"moneda":"COP","fecha":"2026-11-28T23:29:29.830614+00:00"}
Partition:0	Offset:0	CTA-1002	{"id":"c7f16f16-bcbf-4d92-9676-1bb3fdd3f40a","cuenta":"CTA-1002","monto":8234.83,"moneda":"COP","fecha":"2026-11-28T23:29:29.823891+00:00"}
Partition:1	Offset:0	CTA-1001	{"id":"7f2acd17-fa9d-4cca-b621-62bf0ba78c6a","cuenta":"CTA-1001","monto":40365.55,"moneda":"COP","fecha":"2026-11-28T23:29:29.760044+00:00"}
Processed a total of 9 messages
```

De la lectura se dejó solo el primer pago de cada partición. Los montos, los id y el orden en que salen las particiones cambian de una corrida a otra. Lo que debe coincidir es la partición de cada cuenta y que cada una tenga sus 3 pagos con offsets 0, 1 y 2.

**Qué preguntar al grupo.**
- ¿Qué cuentas cambiaron de partición respecto del paso 3 y cuál no?
- ¿Por qué hubo que borrar el topic antes de publicar de nuevo?
- Si mañana el topic pasa de 3 a 6 particiones, ¿seguirían cayendo las cuentas en las mismas particiones?

### Paso 6. Procesar los pagos con el consumidor .NET

**Predicción correcta.** El consumidor se une al grupo `procesador-pagos`, recibe las tres particiones porque es el único miembro y procesa los 9 pagos. Como el grupo no tiene offsets y `auto.offset.reset` es `earliest`, empieza desde el inicio. Los pagos de una cuenta salen en su orden. Con Ctrl+C cierra, confirma y entrega las particiones.

**Salida real.**

```
[consumidor] $ dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
(4 s hasta ver los 9 pagos)
[consumidor] Ctrl+C
----- terminal consumidor -----
[INFO] Leyendo el topic pagos-act03 con el grupo procesador-pagos. Ctrl+C para detener.
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=0 clave=CTA-1010 monto=28839.88 COP
[OK] partición=2 offset=1 clave=CTA-1010 monto=40884.41 COP
[OK] partición=2 offset=2 clave=CTA-1010 monto=23937.02 COP
[OK] partición=1 offset=0 clave=CTA-1001 monto=40365.55 COP
[OK] partición=1 offset=1 clave=CTA-1001 monto=2305.7 COP
[OK] partición=1 offset=2 clave=CTA-1001 monto=7329.19 COP
[OK] partición=0 offset=0 clave=CTA-1002 monto=8234.83 COP
[OK] partición=0 offset=1 clave=CTA-1002 monto=23492.23 COP
[OK] partición=0 offset=2 clave=CTA-1002 monto=7182.44 COP
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
----- fin terminal consumidor -----
```

Las líneas `[consumidor]`, las de paréntesis y las de `-----` son anotaciones del RECORRIDO y el alumno no las ve. El tiempo hasta el primer pago varía, en el RECORRIDO fueron 4 s y en las notas unos 5 s, por la unión al grupo. El orden entre particiones cambia de una corrida a otra. Lo que debe coincidir es que salen 9 pagos y que dentro de cada partición los offsets van 0, 1 y 2.

**Qué preguntar al grupo.**
- ¿El orden se respetó entre todas las cuentas o solo dentro de cada cuenta?
- ¿Por qué el consumidor recibió las tres particiones?
- ¿Qué crees que pasaría si lo vuelves a iniciar ahora con el mismo grupo?

### Paso 7. Revisar el grupo con la CLI

**Predicción correcta.** El consumidor está detenido, así que el grupo no tiene miembros activos. Cada partición tiene 3 pagos y el grupo confirmó los 3, por lo que CURRENT-OFFSET y LOG-END-OFFSET valen 3 y el LAG es 0.

**Salida real.**

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group procesador-pagos

Consumer group 'procesador-pagos' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
procesador-pagos pagos-act03     0          3               3               0               -               -               -
procesador-pagos pagos-act03     1          3               3               0               -               -               -
procesador-pagos pagos-act03     2          3               3               0               -               -               -
```

Esta salida no varía si el alumno siguió los pasos.

**Qué preguntar al grupo.**
- ¿Qué significa que CURRENT-OFFSET sea 3 si el último pago tiene offset 2?
- ¿Por qué las columnas CONSUMER-ID y HOST muestran un guion?
- ¿Qué valores verías si hubieras detenido el consumidor después del cuarto pago?

### Paso 8. Probar acks igual a 1

**Predicción correcta.** Con `acks` en 1 y la idempotencia activa el productor no arranca. librdkafka rechaza la combinación al construir el cliente, antes de conectarse, y la aplicación termina con código 2. Al agregar `enable.idempotence=false` el productor publica los 9 pagos y cada partición de `pagos-act03-acks` queda con 3. Con acks 1 el broker confirma apenas el líder escribe. Si el líder cae antes de copiar el pago a sus réplicas, ese pago ya confirmado se pierde. En este laboratorio hay un solo broker y replicación 1, así que la diferencia no se ve en la salida y se explica.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03-acks --partitions 3 --replication-factor 1
Created topic pagos-act03-acks.
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1
[ERROR] `acks` must be set to `all` when `enable.idempotence` is true
(código de salida 2)
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1 --Kafka:enable.idempotence=false
[INFO] Publicando 9 pagos en el topic pagos-act03-acks por 127.0.0.1:32100
[OK] 9 pagos entregados
(código de salida 0)
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03-acks
pagos-act03-acks:0:3
pagos-act03-acks:1:3
pagos-act03-acks:2:3
```

Se omitieron las nueve líneas `[OK] Entregado`, que repiten el reparto del paso 5. El topic aparte evita mezclar estos pagos con los de `pagos-act03`. Si se publicaran ahí quedarían 18 pagos y 9 de lag, y `verificar.sh` fallaría.

**Qué preguntar al grupo.**
- ¿Qué pago se podría perder con acks 1 y en qué momento exacto?
- ¿Por qué la idempotencia necesita que todas las réplicas confirmen?
- ¿Por qué los cambios van por línea de comandos y no en `mi-productor.json`?

#### Demostración opcional del relator, valores efectivos

Este paso no está en la guía del alumno. Sirve para mostrar que el valor por defecto de `acks` es all aunque el archivo no lo diga, y que en Confluent.Kafka 2.16 la idempotencia viene apagada si nadie la fija. Confluent.Kafka no expone estos valores en su API pública, así que `valores-efectivos.cs` los lee de librdkafka con el cliente en marcha. No toca ningún topic.

Se ejecuta desde la carpeta de la solución. Primero `cd soluciones/ACT-03` y después

```
$ dotnet run valores-efectivos.cs
Sin fijar acks ni enable.idempotence. librdkafka 2.16.0
  enable.idempotence = false
  acks = -1
Con acks 1 y sin fijar enable.idempotence. librdkafka 2.16.0
  enable.idempotence = false
  acks = 1
Con enable.idempotence true y sin fijar acks. librdkafka 2.16.0
  enable.idempotence = true
  acks = -1
```

`acks = -1` significa all. El programa declara el paquete `Confluent.Kafka@2.16.0` en su primera línea. Pregunta al grupo por qué el archivo del curso fija `enable.idempotence` en true si `acks` ya queda en all sin fijarlo.

## Errores típicos

**El productor dice que falta completar.**
- Síntoma. `[ERROR] Falta completar Kafka:bootstrap.servers` o `Kafka:partitioner` después de editar.
- Causa. El archivo no se guardó, se editó la plantilla en vez de `mi-productor.json` o el valor quedó sin comillas.
- Solución. Guardar `mi-productor.json` en `practicas/ACT-03-productor-y-consumidor` y dejar cada valor entre comillas. En `partitioner` del paso 3 van dos comillas sin nada entre ellas.

**CTA-1001 sale en otra partición que la CLI.**
- Síntoma. En el paso 5 `CTA-1001` sigue en la partición 2 o el consumidor del paso 4 muestra la cuenta en dos particiones.
- Causa. El particionador por defecto de .NET es `consistent_random` y el de la CLI y el HTTP Bridge es murmur2. Pasa si `partitioner` no quedó en `murmur2_random` o si no se borró el topic antes de publicar de nuevo.
- Solución. Escribir `murmur2_random` en `partitioner`, guardar, borrar y crear el topic y publicar una sola vez.

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --delete --topic pagos-act03
```

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
```

**La creación dice que el topic está marcado para borrarse.**
- Síntoma. En el paso 5 la creación falla justo después del borrado.
- Causa. El broker tarda un momento en soltar el nombre.
- Solución. Esperar unos segundos y repetir la creación, como indica la guía del alumno.

**Un comando de la CLI tarda un minuto y falla.**
- Síntoma. El productor de consola del paso 4 se queda esperando cerca de 60 s antes de fallar.
- Causa. El topic no existe y el broker no crea topics de forma automática. Pasa si se saltó la creación o se escribió mal el nombre.
- Solución. Crear el topic con el comando del paso 1 y repetir.

**El consumidor de consola no muestra pagos.**
- Síntoma. Al repetir la lectura del paso 4 o del paso 5 no aparece nada aunque lleva `--from-beginning`.
- Causa. Se quitó `--command-property enable.auto.commit=false` y el grupo `lectura-act03` confirmó offsets. `--from-beginning` no aplica si el grupo ya tiene offset confirmado.
- Solución. Copiar el comando completo, en una sola línea, tal como está en la guía. Si el grupo ya confirmó, `restaurar.sh` o `preparar.sh` lo borran junto con todo lo demás.

**Avisos por --property.**
- Síntoma. El productor o el consumidor de consola avisan que una opción está obsoleta.
- Causa. En la CLI 4.2.1 `--property` está obsoleto.
- Solución. Usar `--reader-property` en el productor y `--formatter-property` en el consumidor, como en la guía.

**Un script de Apache falla con la ruta.**
- Síntoma. Un comando de Kafka falla apenas se ejecuta, aunque Kafka responde.
- Causa. Se llamó un script de `tools/` en vez del envoltorio, y la ruta del repo tiene espacios.
- Solución. Usar siempre los comandos de `cli/` tal como están en la guía.

**Ctrl+C en Git Bash.**
- Síntoma. En la Ventana 2 el consumidor no muestra `[OK] Consumidor cerrado` y el paso 7 no muestra lag 0.
- Causa. La ventana se cerró o el proceso murió de golpe en vez de cerrarse con Ctrl+C. En la ventana de Git Bash del escritorio en Windows, Ctrl+C cierra en orden a un consumidor .NET. Se probó el 30 de noviembre de 2026 con el consumidor de ACT-05, que cerró en orden y dejó lag 0.
- Solución. Revisar el describe del paso 7. El consumidor confirma de forma automática mientras procesa, así que conviene esperar unos segundos después del último pago antes de presionar Ctrl+C. Si el lag no queda en cero, iniciar de nuevo el consumidor, esperar y detenerlo.

**preparar.sh se detiene por un consumidor conectado.**
- Síntoma. `[ERROR] El grupo procesador-pagos tiene 1 consumidor(es) conectado(s). Deténgalos con Ctrl+C y repita.`
- Causa. El consumidor .NET sigue abierto en la Ventana 2.
- Solución. Detenerlo con Ctrl+C y repetir el script. Si se cerró la ventana de golpe, el grupo lo mantiene unos 45 s antes de darlo por caído.

**El productor con acks 1 no arranca.**
- Síntoma. `` [ERROR] `acks` must be set to `all` when `enable.idempotence` is true ``.
- Causa. Es lo esperado en el primer comando del paso 8. La idempotencia exige acks all.
- Solución. Ejecutar el segundo comando del paso 8, que agrega `--Kafka:enable.idempotence=false`.

**verificar.sh dice que el topic tiene 18 pagos o que el archivo fija acks.**
- Síntoma. `[ERROR] El topic pagos-act03 tiene 18 pagos y se esperaban 9` o `[ERROR] mi-productor.json fija acks`.
- Causa. Se publicó dos veces en `pagos-act03`, se olvidó `--Aplicacion:Topic=pagos-act03-acks` en el paso 8 o se agregó `acks` al archivo.
- Solución. Quitar `acks` del archivo. Para el topic, borrarlo, crearlo, publicar una sola vez y procesar con el consumidor, como en los pasos 5 y 6.

**Aviso de idempotencia al primer envío.**
- Síntoma. El primer productor después de levantar Kafka muestra una vez `Failed to acquire idempotence PID ... Coordinator load in progress`.
- Causa. El broker aún está cargando su coordinador.
- Solución. Ninguna. El productor reintenta solo y entrega todo.

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Valores que faltan en cada plantilla | | En el productor `bootstrap.servers` y `partitioner`. En el consumidor `bootstrap.servers` y `group.id` |
| 2. Lo que hace el productor sin completar | | No se conecta. Imprime un `[ERROR] Falta completar` por cada valor pendiente y termina con código 2 |
| 3. Partición de cada cuenta con el particionador por defecto | | `CTA-1001` en la 2, `CTA-1002` y `CTA-1010` en la 0. La partición 1 queda vacía |
| 4. Partición de CTA-1001 publicada con la CLI | | La 1, con offset 0. No coincide con la 2 que eligió .NET |
| 5. Partición de cada cuenta con murmur2_random | | `CTA-1001` en la 1, `CTA-1002` en la 0 y `CTA-1010` en la 2. Las tres particiones reciben pagos |
| 6. Pagos que procesa el consumidor .NET | | 9 pagos, en orden dentro de cada partición. El orden entre particiones varía |
| 7. CURRENT-OFFSET y LAG del grupo procesador-pagos | | CURRENT-OFFSET 3, LOG-END-OFFSET 3 y LAG 0 en las tres particiones |
| 8. Productor con acks 1 e idempotencia activa | | No arranca. `` [ERROR] `acks` must be set to `all` when `enable.idempotence` is true `` y código 2 |
| 8. Productor con acks 1 e idempotencia desactivada | | Entrega 9 pagos y cada partición de `pagos-act03-acks` queda con 3 |

La columna de predicciones es de cada alumno. Los montos y los id de los pagos cambian en cada corrida. Las particiones de cada cuenta y los offsets finales deben coincidir.

**Partición de cada cuenta**

| Cuenta | Paso 3, .NET por defecto | Paso 4, CLI | Paso 5, .NET con murmur2_random |
|---|---|---|---|
| CTA-1001 | 2 | 1 | 1 |
| CTA-1002 | 0 | no se publica | 0 |
| CTA-1010 | 0 | no se publica | 2 |

En el paso 4 solo se publica `CTA-1001` con la CLI. Según `verificar.sh`, la CLI asigna la partición 0 a `CTA-1002` y la 2 a `CTA-1010`, las mismas del paso 5.

**Propiedades revisadas**

| Archivo | Propiedad | Valor que quedó | Para qué sirve |
|---|---|---|---|
| mi-productor.json | bootstrap.servers | `127.0.0.1:32100` | Dirección del broker por la que el cliente se conecta al clúster |
| mi-productor.json | enable.idempotence | `true` | El broker descarta los duplicados que causan los reintentos y conserva el orden por partición. Exige acks all |
| mi-productor.json | partitioner | `murmur2_random` | Calcula la partición de cada clave igual que Java, la CLI y el HTTP Bridge |
| mi-productor.json | message.timeout.ms | `30000` | Tiempo máximo para entregar un pago, con sus reintentos, antes de darlo por fallido |
| mi-productor.json | acks, que no se fija | all, que librdkafka muestra como `-1` | El productor espera que todas las réplicas en sincronía escriban el pago antes de darlo por entregado |
| mi-consumidor.json | bootstrap.servers | `127.0.0.1:32100` | Dirección del broker |
| mi-consumidor.json | group.id | `procesador-pagos` | Grupo con el que el consumidor se reparte las particiones y guarda sus offsets |
| mi-consumidor.json | auto.offset.reset | `earliest` | Si el grupo no tiene offset confirmado, empieza desde el inicio del topic |
| mi-consumidor.json | enable.auto.commit | `true` | El cliente confirma los offsets de forma periódica mientras procesa, y también al cerrar |

**Configuración y salidas.** Los dos archivos deben quedar iguales a los de `practicas/ACT-03-productor-y-consumidor/restaurar/`.

`restaurar/productor.json`

```
{
  "Kafka": {
    "bootstrap.servers": "127.0.0.1:32100",
    "enable.idempotence": "true",
    "partitioner": "murmur2_random",
    "message.timeout.ms": "30000"
  },
  "Aplicacion": {
    "Topic": "pagos-act03",
    "Cuentas": ["CTA-1001", "CTA-1002", "CTA-1010"],
    "Cantidad": "9"
  }
}
```

`restaurar/consumidor.json`

```
{
  "Kafka": {
    "bootstrap.servers": "127.0.0.1:32100",
    "group.id": "procesador-pagos",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": "true"
  },
  "Aplicacion": {
    "Topic": "pagos-act03"
  }
}
```

Las salidas de los pasos 3 a 8 deben tener la forma de las que aparecen arriba en cada paso.

**Preguntas**

1. Tu archivo no fija `acks`. ¿Qué valor aplica entonces el cliente y qué espera el productor antes de dar un pago por entregado?
   Aplica all, que librdkafka guarda como `-1`. El productor espera que el líder y todas las réplicas en sincronía escriban el pago. En este laboratorio hay una sola réplica, así que basta con el líder, pero en un clúster real son varias.
2. ¿Qué se perdería con acks igual a 1, y por qué la idempotencia no se puede usar con ese valor?
   Con acks 1 el broker confirma cuando el líder escribe. Si el líder cae antes de copiar el pago a las réplicas, otra réplica asume como líder sin ese pago y el productor ya lo dio por entregado. La idempotencia promete que no hay duplicados ni huecos en la secuencia de cada partición, y eso solo se cumple si todas las réplicas en sincronía tienen el pago. Por eso librdkafka rechaza la combinación al construir el productor.
3. ¿Por qué hace falta `murmur2_random` en el productor .NET si el mismo topic recibe pagos de la CLI o del HTTP Bridge? Apóyate en la tabla de particiones y en lo que viste en el paso 4.
   Sin él, .NET usa `consistent_random` y `CTA-1001` cae en la 2 mientras la CLI la deja en la 1. La cuenta queda repartida en dos particiones y un consumidor puede procesar sus pagos fuera de orden. Con `murmur2_random` las dos vías eligen la misma partición para cada cuenta.
4. ¿Qué muestra el describe del paso 7 sobre lo que procesó el consumidor .NET?
   Que el grupo no tiene miembros activos porque el consumidor se detuvo, y que en cada partición confirmó la posición 3, igual al final del log. El LAG es 0, así que procesó y confirmó los 9 pagos.

## Criterio de logro

**Entregable.** Configuración de ambos clientes, salidas de ejecución y de la CLI y una explicación de cada propiedad revisada.

**Criterio de logro.** El consumidor .NET procesa los eventos publicados por el productor .NET, la explicación describe la configuración de ProducerConfig y el efecto de bajar acks, y la CLI muestra el grupo de consumidores con lag en cero al terminar.

`verificar.sh` comprueba la parte que se puede medir. Revisa que los dos archivos no tengan `COMPLETAR`, que `partitioner` sea `murmur2_random`, que el productor no fije `acks`, que `pagos-act03` tenga 3 particiones y 9 pagos, que cada cuenta tenga sus 3 pagos en la partición que le asigna la CLI y que `procesador-pagos` haya confirmado los 9 con lag 0. Lee el topic sin grupo, así que no deja offsets. No revisa `pagos-act03-acks` ni la bitácora. La explicación de las propiedades y del efecto de bajar acks la revisas tú en la bitácora.

```
bash practicas/ACT-03-productor-y-consumidor/verificar.sh
```

Salida en OK del RECORRIDO

```
[OK] mi-productor.json existe y no tiene valores COMPLETAR
[OK] mi-consumidor.json existe y no tiene valores COMPLETAR
[OK] mi-productor.json tiene partitioner murmur2_random
[OK] mi-productor.json no fija acks
[OK] El topic pagos-act03 tiene 3 particiones
[OK] El topic pagos-act03 tiene 9 pagos
[OK] CTA-1001 tiene sus 3 pagos en la partición 1, la misma que le asigna la CLI
[OK] CTA-1002 tiene sus 3 pagos en la partición 0, la misma que le asigna la CLI
[OK] CTA-1010 tiene sus 3 pagos en la partición 2, la misma que le asigna la CLI
[OK] El grupo procesador-pagos confirmó los 9 pagos (lag 0)

[OK] ACT-03 completa
exit=0
```

Cada punto pendiente sale con `[ERROR]` y una línea `Pista`, y el script termina con código 1.

## Si el grupo se atrasa

- El paso 2 se puede mostrar en pantalla con la salida del RECORRIDO. Solo enseña que la aplicación no arranca con valores pendientes.
- El paso 4 se puede mostrar en pantalla con la tabla de particiones de la bitácora resuelta. Lo importante es que `CTA-1001` queda en dos particiones.
- El paso 8 se puede mostrar en pantalla. Basta el error del primer comando y la explicación de qué se pierde con acks 1. No lo revisa `verificar.sh`.
- Los pasos 3, 5, 6 y 7 conviene que cada alumno los haga, porque producen lo que revisa `verificar.sh`.

Usa `restaurar.sh` cuando un alumno no alcanza a terminar o deja el topic en un estado que no se arregla en un minuto, por ejemplo con pagos duplicados.

```
bash practicas/ACT-03-productor-y-consumidor/restaurar.sh
```

El script hace esto, sin intervención.
1. Ejecuta `preparar.sh`, que compila y borra los topics `pagos-act03` y `pagos-act03-acks`, los grupos `procesador-pagos` y `lectura-act03` y los archivos `mi-productor.json` y `mi-consumidor.json`. Si hay un consumidor conectado al grupo se detiene y pide cerrarlo.
2. Copia `restaurar/productor.json` y `restaurar/consumidor.json` a `mi-productor.json` y `mi-consumidor.json`.
3. Crea `pagos-act03` con 3 particiones.
4. Publica los 9 pagos con el productor .NET.
5. Inicia el consumidor .NET, espera a que procese los 9 y el grupo quede con lag 0, y lo detiene.
6. Termina con `[OK] ACT-03 restaurada en su estado final`.

No crea `pagos-act03-acks` ni repite los pasos 2, 4 y 8. Los archivos del alumno se pierden, así que pídele que copie su contenido a la bitácora antes. Después `verificar.sh` debe terminar en `[OK] ACT-03 completa` y el alumno puede seguir con ACT-04.
