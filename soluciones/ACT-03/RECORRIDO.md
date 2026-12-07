# ACT-03 · Recorrido verificado

Material del instructor. Cada bloque es la salida real, sin editar, de una corrida
hecha el 28 de noviembre de 2026 en la Mac del laboratorio, con Kafka 4.2.1, .NET 10
y Confluent.Kafka 2.16. Los comandos se escriben desde la raíz del repo.

El consumidor corrió en su propia terminal, un proceso aparte cuya salida se muestra
entre `----- terminal` y `----- fin terminal`. "Ctrl+C" se envió como SIGINT. La línea
`<<< t=... >>>` marca los segundos desde R1. Las líneas entre paréntesis son
anotaciones del registro. Las ediciones de los JSON las hizo el script y el archivo
se muestra después de cada una.

## Punto de partida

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

## Recorrido R1 a R9

### R1

```

<<< t=0 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
Created topic pagos-act03.
$ cp practicas/ACT-03-productor-y-consumidor/plantillas/productor.json practicas/ACT-03-productor-y-consumidor/mi-productor.json
$ cp practicas/ACT-03-productor-y-consumidor/plantillas/consumidor.json practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
$ cat practicas/ACT-03-productor-y-consumidor/mi-productor.json
{
  "Kafka": {
    "bootstrap.servers": "COMPLETAR",
    "enable.idempotence": "true",
    "partitioner": "COMPLETAR",
    "message.timeout.ms": "30000"
  },
  "Aplicacion": {
    "Topic": "pagos-act03",
    "Cuentas": ["CTA-1001", "CTA-1002", "CTA-1010"],
    "Cantidad": "9"
  }
}
$ cat practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
{
  "Kafka": {
    "bootstrap.servers": "COMPLETAR",
    "group.id": "COMPLETAR",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": "true"
  },
  "Aplicacion": {
    "Topic": "pagos-act03"
  }
}
```

### R2

```

<<< t=1 s >>>
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
[ERROR] Falta completar Kafka:bootstrap.servers
[ERROR] Falta completar Kafka:partitioner
(código de salida 2)
```

### R3

```

<<< t=1 s >>>
(mi-productor.json después de editarlo)
{
  "Kafka": {
    "bootstrap.servers": "127.0.0.1:32100",
    "enable.idempotence": "true",
    "partitioner": "",
    "message.timeout.ms": "30000"
  },
  "Aplicacion": {
    "Topic": "pagos-act03",
    "Cuentas": ["CTA-1001", "CTA-1002", "CTA-1010"],
    "Cantidad": "9"
  }
}
(mi-consumidor.json después de editarlo)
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

### R4

```

<<< t=2 s >>>
$ echo 'CTA-1001|{"id":"a0300000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":10000.00,"moneda":"COP","fecha":"2026-11-27T10:00:00-05:00"}' | cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --reader-property parse.key=true --reader-property 'key.separator=|'
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --group lectura-act03 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 10
Partition:2	Offset:0	CTA-1001	{"id":"cb131c78-1b53-4c17-bb90-f7e325f27924","cuenta":"CTA-1001","monto":7053.45,"moneda":"COP","fecha":"2026-11-28T23:29:22.152319+00:00"}
Partition:2	Offset:1	CTA-1001	{"id":"099d1c82-8e4e-47d4-983f-c46e781c10af","cuenta":"CTA-1001","monto":382.21,"moneda":"COP","fecha":"2026-11-28T23:29:22.228482+00:00"}
Partition:2	Offset:2	CTA-1001	{"id":"1e9da4a5-2552-4ff8-8d44-970563fdd53e","cuenta":"CTA-1001","monto":8913.74,"moneda":"COP","fecha":"2026-11-28T23:29:22.250875+00:00"}
Partition:0	Offset:0	CTA-1002	{"id":"27f160d0-bfd4-4518-ba0e-79e7aaacde8c","cuenta":"CTA-1002","monto":22753.42,"moneda":"COP","fecha":"2026-11-28T23:29:22.21403+00:00"}
Partition:0	Offset:1	CTA-1010	{"id":"d8026630-29b7-493c-b8e8-edc9efe8f28d","cuenta":"CTA-1010","monto":28086.32,"moneda":"COP","fecha":"2026-11-28T23:29:22.221588+00:00"}
Partition:0	Offset:2	CTA-1002	{"id":"0d27e055-0ab0-45fa-9d3f-88fa9ad78752","cuenta":"CTA-1002","monto":11240.17,"moneda":"COP","fecha":"2026-11-28T23:29:22.23663+00:00"}
Partition:0	Offset:3	CTA-1010	{"id":"be9ec8ae-3e84-4623-8169-b656b5c4e68c","cuenta":"CTA-1010","monto":22346.9,"moneda":"COP","fecha":"2026-11-28T23:29:22.244261+00:00"}
Partition:0	Offset:4	CTA-1002	{"id":"b5e58f15-8f19-4468-9953-8130cf9c6f39","cuenta":"CTA-1002","monto":1010.26,"moneda":"COP","fecha":"2026-11-28T23:29:22.259403+00:00"}
Partition:0	Offset:5	CTA-1010	{"id":"621a03d3-544d-41c6-b0b0-fe1a2c049877","cuenta":"CTA-1010","monto":37933.49,"moneda":"COP","fecha":"2026-11-28T23:29:22.266381+00:00"}
Partition:1	Offset:0	CTA-1001	{"id":"a0300000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":10000.00,"moneda":"COP","fecha":"2026-11-27T10:00:00-05:00"}
Processed a total of 10 messages
```

### R5

```

<<< t=7 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --delete --topic pagos-act03
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
Created topic pagos-act03.
(mi-productor.json después de editarlo)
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
Partition:2	Offset:1	CTA-1010	{"id":"5594767d-663c-4d83-b9f4-cd4daf7cd224","cuenta":"CTA-1010","monto":40884.41,"moneda":"COP","fecha":"2026-11-28T23:29:29.855078+00:00"}
Partition:2	Offset:2	CTA-1010	{"id":"43fe33ce-2dd5-4970-8bf9-e8843289be5e","cuenta":"CTA-1010","monto":23937.02,"moneda":"COP","fecha":"2026-11-28T23:29:29.878033+00:00"}
Partition:0	Offset:0	CTA-1002	{"id":"c7f16f16-bcbf-4d92-9676-1bb3fdd3f40a","cuenta":"CTA-1002","monto":8234.83,"moneda":"COP","fecha":"2026-11-28T23:29:29.823891+00:00"}
Partition:0	Offset:1	CTA-1002	{"id":"60f08f96-4fe3-4b26-82f6-2406cd54ceac","cuenta":"CTA-1002","monto":23492.23,"moneda":"COP","fecha":"2026-11-28T23:29:29.846833+00:00"}
Partition:0	Offset:2	CTA-1002	{"id":"56d624b1-f482-4bf4-9725-01be1a6d0972","cuenta":"CTA-1002","monto":7182.44,"moneda":"COP","fecha":"2026-11-28T23:29:29.870617+00:00"}
Partition:1	Offset:0	CTA-1001	{"id":"7f2acd17-fa9d-4cca-b621-62bf0ba78c6a","cuenta":"CTA-1001","monto":40365.55,"moneda":"COP","fecha":"2026-11-28T23:29:29.760044+00:00"}
Partition:1	Offset:1	CTA-1001	{"id":"360bc6c6-087e-4fef-aa82-585bf37150c4","cuenta":"CTA-1001","monto":2305.7,"moneda":"COP","fecha":"2026-11-28T23:29:29.839354+00:00"}
Partition:1	Offset:2	CTA-1001	{"id":"706459db-b6ba-4e24-a53f-cd4e67edc011","cuenta":"CTA-1001","monto":7329.19,"moneda":"COP","fecha":"2026-11-28T23:29:29.862636+00:00"}
Processed a total of 9 messages
```

### R6

```

<<< t=14 s >>>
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

### R7

```

<<< t=20 s >>>
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group procesador-pagos

Consumer group 'procesador-pagos' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
procesador-pagos pagos-act03     0          3               3               0               -               -               -
procesador-pagos pagos-act03     1          3               3               0               -               -               -
procesador-pagos pagos-act03     2          3               3               0               -               -               -
```

### R8

```

<<< t=21 s >>>
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03-acks --partitions 3 --replication-factor 1
Created topic pagos-act03-acks.
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1
[ERROR] `acks` must be set to `all` when `enable.idempotence` is true
(código de salida 2)
$ dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1 --Kafka:enable.idempotence=false
[INFO] Publicando 9 pagos en el topic pagos-act03-acks por 127.0.0.1:32100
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
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03-acks
pagos-act03-acks:0:3
pagos-act03-acks:1:3
pagos-act03-acks:2:3
```

### R9

```

<<< t=23 s >>>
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

## Tiempo

R1 a R9 tomó 24 s, dirigido por script. Un alumno que edita los archivos y lee cada
salida tardará bastante más. Ese tiempo no está medido.

## Estado final

```
$ bash practicas/ACT-03-productor-y-consumidor/verificar.sh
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

## Programa de R9

Confluent.Kafka no expone los valores efectivos en su API pública. Con
`--Kafka:debug=conf` librdkafka solo lista las propiedades que se cambiaron, así que
acks y enable.idempotence no aparecen si nadie los fija. Este programa los lee del
cliente en marcha con las funciones de librdkafka. Se guarda como
valores-efectivos.cs en una carpeta fuera de src/ y se ejecuta con
`dotnet run valores-efectivos.cs`. No toca ningún topic.

```csharp
#:package Confluent.Kafka@2.16.0
#:property PublishAot=false
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;

// rd_kafka_conf(rk) devuelve la configuración ya resuelta del cliente en marcha.
[DllImport("librdkafka")] static extern IntPtr rd_kafka_conf(IntPtr rk);
[DllImport("librdkafka")] static extern int rd_kafka_conf_get(IntPtr conf, string nombre, byte[] destino, ref UIntPtr largo);
// acks es una propiedad de topic. Se lee de la configuración por defecto de los topics del cliente.
[DllImport("librdkafka")] static extern IntPtr rd_kafka_default_topic_conf_dup(IntPtr rk);
[DllImport("librdkafka")] static extern int rd_kafka_topic_conf_get(IntPtr conf, string nombre, byte[] destino, ref UIntPtr largo);

Mostrar("Sin fijar acks ni enable.idempotence", new ProducerConfig { BootstrapServers = "127.0.0.1:32100" });
Mostrar("Con acks 1 y sin fijar enable.idempotence", new ProducerConfig { BootstrapServers = "127.0.0.1:32100", Acks = Acks.Leader });
Mostrar("Con enable.idempotence true y sin fijar acks", new ProducerConfig { BootstrapServers = "127.0.0.1:32100", EnableIdempotence = true });

static void Mostrar(string caso, ProducerConfig config)
{
    using var productor = new ProducerBuilder<string, string>(config).Build();
    var interno = productor.Handle.GetType().GetProperty("LibrdkafkaHandle", BindingFlags.NonPublic | BindingFlags.Instance)!;
    var rk = ((SafeHandle)interno.GetValue(productor.Handle)!).DangerousGetHandle();

    Console.WriteLine($"{caso}. librdkafka {Library.VersionString}");
    var destino = new byte[256];
    var largo = (UIntPtr)destino.Length;
    Escribir("enable.idempotence", rd_kafka_conf_get(rd_kafka_conf(rk), "enable.idempotence", destino, ref largo), destino, largo);
    largo = (UIntPtr)destino.Length;
    Escribir("acks", rd_kafka_topic_conf_get(rd_kafka_default_topic_conf_dup(rk), "acks", destino, ref largo), destino, largo);
}

static void Escribir(string nombre, int resultado, byte[] destino, UIntPtr largo) =>
    Console.WriteLine($"  {nombre} = {(resultado == 0 ? Encoding.UTF8.GetString(destino, 0, (int)largo - 1) : $"no disponible ({resultado})")}");
```

## Notas para la guía del instructor

### Particionador

| Cuenta | CLI | .NET sin partitioner | .NET con murmur2_random |
|---|---|---|---|
| CTA-1001 | 1 | 2 | 1 |
| CTA-1002 | 0 | 0 | 0 |
| CTA-1010 | 2 | 0 | 2 |

- Sin partitioner, .NET usa consistent_random, que es CRC32. Dos cuentas cambian de
  partición y CTA-1002 coincide por casualidad. Por eso R4 compara con CTA-1001.
- En R4 la cuenta CTA-1001 queda en dos particiones a la vez y pierde su orden.
- Sin partitioner la partición 1 queda vacía.

### Configuración

- El valor vacío del partitioner es lo mismo que no ponerlo. COMPLETAR no pasa y
  la aplicación termina con código 2 sin conectarse.
- R8 publica en pagos-act03-acks, que preparar.sh también borra. Si publicara en
  pagos-act03 quedarían 18 pagos y 9 de lag.

### acks e idempotencia

- Sin fijar nada, enable.idempotence es false y acks es -1, que significa all.
  Con enable.idempotence true, acks también es -1.
- El error de R8 sale al construir el productor, antes de conectarse. La aplicación
  lo muestra en una sola línea [ERROR] y termina con código 2.
- La documentación de librdkafka 2.16.0 dice lo mismo. enable.idempotence tiene
  false por defecto y acks tiene -1. La fila de enable.idempotence agrega
  "Producer instantation will fail if user-supplied configuration is incompatible."
  Está en https://raw.githubusercontent.com/confluentinc/librdkafka/v2.16.0/CONFIGURATION.md

### Consumidor

- El consumidor tarda unos 5 s en mostrar el primer pago, por la unión al grupo.
- Con Ctrl+C cierra con Close y confirma. En Windows se probó Ctrl+C por consola SSH
  con esta aplicación y la configuración de ACT-04 (29 de noviembre de 2026 en Windows). Con la de ACT-03 se probó SIGINT
  en probar.sh, en las corridas completas (29 y 30 de noviembre de 2026 en Windows).
  Sigue sin probar el Ctrl+C en la ventana de Git Bash del escritorio.
- El primer productor idempotente después de levantar Kafka puede mostrar una vez
  "Failed to acquire idempotence PID ... Coordinator load in progress". Reintenta
  solo y entrega todo.
