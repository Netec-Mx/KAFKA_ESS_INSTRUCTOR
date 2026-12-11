# Práctica 3. Conectar un productor C#/.NET con un consumidor C#/.NET

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Configurar un productor y un consumidor .NET en aplicaciones independientes, explicar el efecto de acks, idempotencia, group.id y auto.offset.reset, y escalar el consumo con varias instancias.

El participante recibe un productor C#/.NET y un consumidor C#/.NET preparados. Completa su configuración para el entorno, publica pagos en JSON con el número de cuenta como clave y los procesa desde .NET. Revisa la configuración de ProducerConfig en Confluent.Kafka, donde acks no se fija y el cliente aplica all por defecto, y la idempotencia se activa de forma explícita, analiza qué se perdería con acks igual a 1, que además exige desactivar la idempotencia y observa con la CLI los offsets y el grupo de consumidores. Configura además el particionador murmur2_random, que no es el predeterminado del cliente, para que cada cuenta caiga en la misma partición que cuando publican el HTTP Bridge o la CLI.

- **Entregable.** Configuración de ambos clientes, salidas de ejecución y de la CLI y una explicación de cada propiedad revisada.

## Objetivo Visual 
![Diagrama de la práctica 3. El productor .NET publica pagos en pagos-act03 y pagos-act03-acks, y el consumidor .NET del grupo procesador-pagos los procesa](images/practica03.png)

## Duración aproximada:
- 50 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-03 |
| Carpeta de la práctica | `practicas/ACT-03-productor-y-consumidor` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 2 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| Topics | `pagos-act03`, `pagos-act03-acks` |
| Grupos de consumidores | `procesador-pagos`, `lectura-act03` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está.
- Las aplicaciones ya vienen compiladas en la carpeta `apps/`. Se ejecutan con `dotnet` y la ruta de la dll.
- Los archivos JSON los editas en tu editor de texto. Guarda cada cambio antes de ejecutar.
- En esta práctica usas dos ventanas de Git Bash, las dos en la carpeta raíz del repositorio.
  La **Ventana 1** es para los topics, el productor .NET y las consultas con la CLI. La **Ventana 2**
  es para el consumidor .NET.

### Tarea 1. Antes de empezar

Tiempo sugerido 3 min

Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-03-productor-y-consumidor/preparar.sh
```

El script compila las aplicaciones y borra lo que haya quedado de una corrida anterior, incluidos
tus archivos `mi-productor.json` y `mi-consumidor.json`. Para seguir, la última línea debe empezar con
`[OK] ACT-03 en su punto de partida`. Si ves una línea con `[ERROR]`, lee la pista que la acompaña,
corrige lo que indica y vuelve a ejecutarlo.

### Tarea 2. Pasos

#### Paso 1. Crear el topic y copiar las plantillas

Tiempo sugerido 4 min

**Para qué sirve.** Creas el topic donde el productor .NET publicará los pagos. Después copias las
dos plantillas de configuración a tus propios archivos, que son los que vas a completar.

**Predicción.** Abre en tu editor `practicas/ACT-03-productor-y-consumidor/plantillas/productor.json` y
`practicas/ACT-03-productor-y-consumidor/plantillas/consumidor.json`. Anota qué valores crees que
faltan para que cada aplicación funcione y para qué sirve cada uno.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
```

```
cp practicas/ACT-03-productor-y-consumidor/plantillas/productor.json practicas/ACT-03-productor-y-consumidor/mi-productor.json
```

```
cp practicas/ACT-03-productor-y-consumidor/plantillas/consumidor.json practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
```

**Qué observar.** El primer comando responde `Created topic pagos-act03.` Los dos `cp` no imprimen nada.
Abre en tu editor los dos archivos nuevos, `mi-productor.json` y `mi-consumidor.json`, en la carpeta
`practicas/ACT-03-productor-y-consumidor`. Anota en la bitácora cada propiedad de la sección `Kafka`
y cuáles tienen el valor `COMPLETAR`.

#### Paso 2. Ejecutar el productor sin completar

Tiempo sugerido 3 min

**Para qué sirve.** Ves qué hace la aplicación cuando su configuración todavía tiene valores
pendientes.

**Predicción.** Anota si crees que el productor llegará a conectarse con Kafka y qué crees que mostrará.

**Ventana 1**

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
```

**Qué observar.** Copia en la bitácora las líneas que imprime y compáralas con las propiedades que
anotaste en el paso 1.

#### Paso 3. Completar la configuración y publicar

Tiempo sugerido 7 min

**Para qué sirve.** Dejas los dos clientes listos para el entorno del curso y publicas los primeros
pagos con el productor .NET. Por ahora el productor usa el particionador que el cliente trae por
defecto.

**Edita `mi-productor.json`.** En la sección `Kafka` cambia `bootstrap.servers` por la dirección del
broker, la misma que llevan después de `--bootstrap-server` todos los comandos de la CLI de esta
guía. En `partitioner` borra la palabra `COMPLETAR` y deja el valor vacío, con las dos comillas y nada
entre ellas. Un valor vacío es lo mismo que no fijar la propiedad. No agregues `acks`. Guarda el archivo.

**Edita `mi-consumidor.json`.** En `bootstrap.servers` pon la misma dirección del broker. En `group.id`
pon `procesador-pagos`, el grupo que consultarás con la CLI en el paso 7. Guarda el archivo.

**Revisa el código.** Abre en tu editor `src/Pagos.Productor/Program.cs` y busca la línea con
`new ProducerConfig`. Ahí la aplicación arma la configuración del productor con lo que pusiste en la
sección `Kafka` de tu archivo. Anota qué propiedades de garantía de entrega fija tu archivo y cuáles
deja en el valor por defecto del cliente.

**Predicción.** Las cuentas son `CTA-1001`, `CTA-1002` y `CTA-1010` y cada pago lleva su cuenta como
clave. Anota si crees que los pagos de una misma cuenta quedarán juntos en una partición y cuántas
particiones crees que recibirán pagos.

**Ventana 1**

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
```

**Qué observar.** El productor imprime una línea por cada pago entregado, con esta forma

```
[INFO] Publicando 9 pagos en el topic pagos-act03 por 127.0.0.1:32100
[OK] Entregado cuenta=... partición=... offset=...
[OK] ... pagos entregados
```

Anota en la bitácora la partición de cada cuenta. Si aún aparece un `[ERROR] Falta completar`, revisa
que guardaste el archivo y que el valor quedó entre comillas.

#### Paso 4. Comparar con la partición que elige la CLI

Tiempo sugerido 6 min

**Para qué sirve.** Publicas un pago de `CTA-1001` con el productor de consola, que usa el
particionador de Java, igual que el HTTP Bridge. Después lees el topic completo mostrando la partición,
el offset y la clave de cada evento. El grupo `lectura-act03` no confirma offsets, así que no cambia
nada en el topic.

**Predicción.** Anota en qué partición crees que la CLI dejará el pago de `CTA-1001` y si crees que
coincidirá con la partición que eligió el productor .NET en el paso 3.

**Ventana 1**

```
echo 'CTA-1001|{"id":"a0300000-0000-4000-8000-000000000001","cuenta":"CTA-1001","monto":10000.00,"moneda":"COP","fecha":"2026-11-27T10:00:00-05:00"}' | cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --reader-property parse.key=true --reader-property 'key.separator=|'
```

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --group lectura-act03 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 10
```

**Qué observar.** El productor de consola no imprime nada cuando todo sale bien. El consumidor muestra
diez líneas y termina solo, con esta forma

```
Partition:...	Offset:...	CTA-...	{"id":"...","cuenta":"CTA-...","monto":...,"moneda":"COP","fecha":"..."}
Processed a total of 10 messages
```

Busca el pago con monto `10000.00`, que es el que publicaste con la CLI. Anota su partición y la de los
otros pagos de `CTA-1001`. Anota también qué pasaría con el orden de los pagos de esa cuenta si una
parte la publica .NET y otra la CLI o el HTTP Bridge.

#### Paso 5. Configurar murmur2_random y publicar de nuevo

Tiempo sugerido 7 min

**Para qué sirve.** Partes con un topic limpio y configuras en el productor .NET el particionador
`murmur2_random`, que calcula la partición de cada clave igual que el cliente de Java.

**Edita `mi-productor.json`.** En `partitioner` escribe `murmur2_random` entre las comillas. No cambies
nada más y guarda el archivo.

**Predicción.** Anota en qué partición crees que caerá ahora cada cuenta y si `CTA-1001` coincidirá
con la partición que le dio la CLI en el paso 4.

**Ventana 1.** Primero borras el topic y lo creas de nuevo.

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --delete --topic pagos-act03
```

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03 --partitions 3 --replication-factor 1
```

El borrado no imprime nada. Si la creación dice que el topic está marcado para borrarse, espera unos
segundos y repite la creación. Debe responder `Created topic pagos-act03.` Después publicas y lees.

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json
```

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03 --group lectura-act03 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 9
```

**Qué observar.** El productor imprime las mismas formas del paso 3 y el consumidor las del paso 4,
esta vez con nueve líneas. Anota la partición de cada cuenta, compárala con la del paso 3 y con la que
eligió la CLI en el paso 4. Anota también cuántas particiones recibieron pagos.

#### Paso 6. Procesar los pagos con el consumidor .NET

Tiempo sugerido 5 min

**Para qué sirve.** El consumidor .NET se une al grupo `procesador-pagos`, recibe las particiones del
topic y procesa cada pago. Al detenerlo con Ctrl+C confirma su posición y sale del grupo.

**Predicción.** Anota cuántos pagos crees que procesará el consumidor y en qué orden crees que
aparecerán los de una misma cuenta.

**Ventana 2**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-consumidor.json
```

**Qué observar.** El consumidor puede tardar unos segundos en mostrar el primer pago, mientras se une
al grupo. La salida tiene esta forma

```
[INFO] Leyendo el topic pagos-act03 con el grupo procesador-pagos. Ctrl+C para detener.
[INFO] Recibe particiones ...
[OK] partición=... offset=... clave=... monto=... COP
```

Cuando deje de imprimir pagos, presiona Ctrl+C en la Ventana 2. En Git Bash sobre Windows es la misma
tecla. Al cerrar imprime estas líneas

```
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones ...
[OK] Consumidor cerrado
```

Anota cuántos pagos procesó y compara la partición de cada cuenta con lo que anotaste en el paso 5.

#### Paso 7. Revisar el grupo con la CLI

Tiempo sugerido 3 min

**Para qué sirve.** Con el consumidor detenido, miras la posición que el grupo `procesador-pagos` dejó
confirmada en cada partición.

**Predicción.** Anota qué CURRENT-OFFSET y qué LAG crees que tendrá cada partición.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group procesador-pagos
```

**Qué observar.** El describe empieza con `Consumer group 'procesador-pagos' has no active members.` y
sigue con una línea por partición, con esta forma

```
GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
procesador-pagos pagos-act03     ...        ...             ...             ...             -               -               -
```

Anota CURRENT-OFFSET, LOG-END-OFFSET y LAG de las tres particiones.

#### Paso 8. Probar acks igual a 1

Tiempo sugerido 6 min

**Para qué sirve.** Ves qué pasa al bajar acks a 1 en un productor que tiene la idempotencia activa.
Lo pruebas en un topic aparte, `pagos-act03-acks`, para no mezclar estos pagos con los de
`pagos-act03`. Los cambios van por línea de comandos y no en tu archivo, que debe quedar sin `acks`.

**Ventana 1.** Primero creas el topic aparte.

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act03-acks --partitions 3 --replication-factor 1
```

Debe responder `Created topic pagos-act03-acks.`

**Predicción.** El siguiente comando ejecuta el productor con `acks` en 1 y deja la idempotencia como
está en tu archivo. Anota qué crees que pasará.

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1
```

Copia en la bitácora lo que imprime y compáralo con tu predicción.

**Predicción.** El siguiente comando agrega además `enable.idempotence` en false. Anota qué crees que
pasará esta vez y cuántos pagos crees que quedarán en el topic.

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-03-productor-y-consumidor/mi-productor.json --Aplicacion:Topic=pagos-act03-acks --Kafka:acks=1 --Kafka:enable.idempotence=false
```

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act03-acks
```

**Qué observar.** La consulta muestra una línea por partición, con esta forma

```
pagos-act03-acks:0:...
pagos-act03-acks:1:...
pagos-act03-acks:2:...
```

Anota lo que imprimió cada ejecución del productor. Con acks igual a 1 el broker confirma apenas el
líder escribe el pago, sin esperar a las réplicas. Anota qué pago se podría perder con esa
configuración y en qué situación.

### Tarea 3. Revisar el avance

Tiempo sugerido 2 min

En la Ventana 1 ejecuta

```
bash practicas/ACT-03-productor-y-consumidor/verificar.sh
```

El script solo revisa, no cambia nada. Cada punto cumplido sale con `[OK]` y la práctica está completa
cuando la última línea dice `[OK] ACT-03 completa`. Un punto pendiente sale con `[ERROR]` y una línea
`Pista` que dice qué falta. Puedes ejecutarlo las veces que quieras.

### Tarea 4. Bitácora

Tiempo sugerido 4 min para completar la explicación de las propiedades y las preguntas

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Valores que faltan en cada plantilla | | |
| 2. Lo que hace el productor sin completar | | |
| 3. Partición de cada cuenta con el particionador por defecto | | |
| 4. Partición de CTA-1001 publicada con la CLI | | |
| 5. Partición de cada cuenta con murmur2_random | | |
| 6. Pagos que procesa el consumidor .NET | | |
| 7. CURRENT-OFFSET y LAG del grupo procesador-pagos | | |
| 8. Productor con acks 1 e idempotencia activa | | |
| 8. Productor con acks 1 e idempotencia desactivada | | |

**Partición de cada cuenta**

| Cuenta | Paso 3, .NET por defecto | Paso 4, CLI | Paso 5, .NET con murmur2_random |
|---|---|---|---|
| CTA-1001 | | | |
| CTA-1002 | | | |
| CTA-1010 | | | |

**Propiedades revisadas**

| Archivo | Propiedad | Valor que quedó | Para qué sirve |
|---|---|---|---|
| mi-productor.json | bootstrap.servers | | |
| mi-productor.json | enable.idempotence | | |
| mi-productor.json | partitioner | | |
| mi-productor.json | message.timeout.ms | | |
| mi-productor.json | acks, que no se fija | | |
| mi-consumidor.json | bootstrap.servers | | |
| mi-consumidor.json | group.id | | |
| mi-consumidor.json | auto.offset.reset | | |
| mi-consumidor.json | enable.auto.commit | | |

**Configuración y salidas.** Pega aquí tus dos archivos `mi-productor.json` y `mi-consumidor.json` como
quedaron, y las salidas de los pasos 3, 4, 5, 6, 7 y 8.

**Preguntas**

1. Tu archivo no fija `acks`. ¿Qué valor aplica entonces el cliente y qué espera el productor antes de dar un pago por entregado?
2. ¿Qué se perdería con acks igual a 1, y por qué la idempotencia no se puede usar con ese valor?
3. ¿Por qué hace falta `murmur2_random` en el productor .NET si el mismo topic recibe pagos de la CLI o del HTTP Bridge? Apóyate en la tabla de particiones y en lo que viste en el paso 4.
4. ¿Qué muestra el describe del paso 7 sobre lo que procesó el consumidor .NET?

### Si te atrasas

Si no alcanzas a terminar, deja la práctica en su estado final con

```
bash practicas/ACT-03-productor-y-consumidor/restaurar.sh
```

Primero ejecuta `preparar.sh`, que borra los topics `pagos-act03` y `pagos-act03-acks`, los grupos
`procesador-pagos` y `lectura-act03` y tus archivos `mi-productor.json` y `mi-consumidor.json`. Después
copia los archivos de configuración completos, crea el topic, publica los pagos con el productor .NET y
los procesa con el consumidor .NET, sin tu intervención. Si quieres conservar tus archivos, copia su
contenido a tu bitácora antes de ejecutarlo. Cuando la última línea diga
`[OK] ACT-03 restaurada en su estado final`, sigue con ACT-04 desde su sección Antes de empezar.

### Resultado esperado
**Criterio de logro.** El consumidor .NET procesa los eventos publicados por el productor .NET, la explicación describe la configuración de ProducerConfig y el efecto de bajar acks, y la CLI muestra el grupo de consumidores con lag en cero al terminar.

Al ejecutar `bash practicas/ACT-03-productor-y-consumidor/verificar.sh`, la última línea dice `[OK] ACT-03 completa`.
