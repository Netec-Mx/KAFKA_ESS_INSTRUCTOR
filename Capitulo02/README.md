# Práctica 2. Comprobar el efecto de claves, particiones y grupos de consumidores

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Predecir y comprobar cómo las claves determinan la partición y el orden, cómo los grupos reparten la carga y cómo estimar throughput y particiones según el volumen de mensajes y la capacidad de producción y de consumo por partición.

El participante crea un topic de pagos con tres particiones y publica eventos con el número de cuenta como clave. Predice y comprueba partición y orden por cuenta, y repite sin clave publicando un volumen suficiente desde un archivo con el productor de consola, para observar que el particionador sticky agrupa los eventos por lotes en una partición antes de cambiar a otra. Levanta uno, dos y cuatro consumidores del mismo grupo y observa el reparto y la falta de asignación del cuarto. Finalmente mide lag con la CLI y reposiciona el grupo. Con datos proporcionados de mensajes por segundo en hora pico y tamaño medio, calcula el throughput pico en mensajes/s y MB/s como preparación para dimensionar particiones en ACT-04.

- **Entregable.** Tabla de predicciones por cuenta y partición, registro de asignaciones, medición del lag, evidencia de reposicionamiento y cálculo del throughput pico para un escenario de tráfico dado.

## Objetivo Visual 
![Diagrama de la práctica 2. Productores de consola con clave y sin clave publican en pagos-act02 y pagos-act02-sin-clave, el grupo liquidacion reparte las particiones entre cuatro consumidores y el grupo lectura-act02 muestra la partición](images/practica02.png)

## Duración aproximada:
- 67 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-02 |
| Carpeta de la práctica | `practicas/ACT-02-claves-particiones-grupos` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 5 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| Topics | `pagos-act02`, `pagos-act02-sin-clave` |
| Grupos de consumidores | `liquidacion`, `lectura-act02` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está. Algunos son largos y se cortan en
  pantalla. Cópialos desde el bloque, no los escribas a mano.
- En esta práctica usas cinco ventanas de Git Bash, todas en la carpeta raíz del repositorio.
  La **Ventana 1** es para crear los topics, publicar y hacer las consultas. Las **Ventanas 2, 3, 4 y 5**
  son para los cuatro consumidores del grupo liquidacion, uno en cada ventana. La Ventana 2 se usa
  también para los consumidores de los pasos 8 y 10, cuando las otras ya están detenidas.

### Tarea 1. Antes de empezar

Tiempo sugerido 3 min

Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-02-claves-particiones-grupos/preparar.sh
```

Para seguir, la última línea debe empezar con `[OK] ACT-02 en su punto de partida`. Si ves una línea
con `[ERROR]`, lee lo que indica, corrígelo y vuelve a ejecutarlo. Si dice que un grupo tiene
consumidores conectados, detenlos con Ctrl+C en su ventana y repite.

### Tarea 2. Pasos

#### Paso 1. Crear el topic y publicar con clave

Tiempo sugerido 5 min

**Para qué sirve.** Creas el topic `pagos-act02` con tres particiones y publicas pagos de cinco cuentas.
Cada línea de `datos/act02-con-clave.txt` lleva la cuenta, una barra `|` y el pago. El productor usa la
cuenta como clave del evento.

**Predicción.** Abre `datos/act02-con-clave.txt` en tu editor. Cuenta cuántos pagos tiene cada cuenta.
Anota en la tabla de cuentas de la bitácora en qué partición crees que caerá cada una, y cuántos eventos
crees que quedarán en cada partición.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act02 --partitions 3 --replication-factor 1
```

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-con-clave.txt
```

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02
```

**Qué observar.** El primer comando responde `Created topic pagos-act02.` El productor no imprime nada
cuando todo sale bien. La consulta muestra una línea por partición, con esta forma

```
pagos-act02:0:...
pagos-act02:1:...
pagos-act02:2:...
```

Anota los tres valores y compáralos con tu predicción.

#### Paso 2. Ver la partición y el orden de cada cuenta

Tiempo sugerido 6 min

**Para qué sirve.** Lees el topic completo mostrando la partición, el offset y la clave de cada evento.
El grupo `lectura-act02` no confirma su posición, así que puedes repetir esta lectura las veces que
quieras.

**Predicción.** Anota si crees que los pagos saldrán en el mismo orden en que están en el archivo, y si
los pagos de una misma cuenta saldrán en orden de secuencia.

**Ventana 1**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group lectura-act02 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 15
```

**Qué observar.** El consumidor termina solo después de leer 15 eventos. Cada línea tiene esta forma

```
Partition:...	Offset:...	CTA-...	{"id":"...","cuenta":"CTA-...","secuencia":...,"monto":...,"moneda":"COP","fecha":"..."}
```

y al final aparece `Processed a total of ... messages`. Completa la tabla de cuentas de la bitácora con
la partición observada de cada cuenta. Para cada cuenta, revisa si el campo `secuencia` avanza en orden.
Compara también el orden general de las líneas con el del archivo.

#### Paso 3. Publicar sin clave un volumen mayor

Tiempo sugerido 7 min

**Para qué sirve.** Creas el topic `pagos-act02-sin-clave` y publicas un archivo con muchos pagos sin
clave. Sin clave, la partición no la decide la cuenta. Cada pago lleva un campo `orden` con su posición en
el archivo, y el último comando agrupa los pagos leídos en tramos seguidos que cayeron en la misma
partición.

**Predicción.** Abre `datos/act02-sin-clave.txt` en tu editor y mira el último valor de `orden` para
saber cuántos pagos tiene. Anota cómo crees que se repartirán entre las tres particiones. ¿Uno a uno
en rotación, en bloques o de otra forma?

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act02-sin-clave --partitions 3 --replication-factor 1
```

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave < datos/act02-sin-clave.txt
```

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave
```

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02-sin-clave --group lectura-act02 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --timeout-ms 10000 2>/dev/null | sed -n 's/^Partition:\([0-9]*\).*"orden":\([0-9]*\).*/\2 \1/p' | sort -n | awk 'NR==1 || $2!=p {if (NR>1) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"; p=$2; d=$1} {h=$1} END {if (NR) print "partición " p ", orden " d " a " h ", " h-d+1 " pagos"}'
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group lectura-act02
```

**Qué observar.** El cuarto comando tarda unos quince segundos o un poco más, porque espera diez
segundos a que no lleguen más pagos. Muestra una línea por tramo, con esta forma

```
partición ..., orden ... a ..., ... pagos
```

Anota los tramos en la bitácora. Fíjate en el tamaño de cada tramo y en si una partición puede recibir
dos tramos seguidos. Si repites la práctica, el reparto puede cambiar. Al final, el describe del grupo
`lectura-act02` te muestra qué guardó ese grupo después de dos lecturas. Anota qué ves y por qué.

#### Paso 4. Un consumidor en el grupo liquidacion

Tiempo sugerido 4 min

**Para qué sirve.** Levantas el primer consumidor del grupo `liquidacion` y miras qué particiones le
asigna Kafka.

**Predicción.** Anota cuántas particiones crees que recibirá un consumidor que está solo en el grupo.

**Ventana 2**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
```

Déjalo abierto. Imprime pagos y se queda esperando más.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** El primer describe muestra una línea por consumidor del grupo, con esta forma

```
GROUP           CONSUMER-ID                                           HOST            CLIENT-ID        #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT
liquidacion     console-consumer-...                                  ...             console-consumer ...             -               ...                  -               -
```

`#PARTITIONS` dice cuántas particiones tiene ese consumidor y `CURRENT-ASSIGNMENT` cuáles. El segundo
describe muestra una línea por partición con CURRENT-OFFSET, LOG-END-OFFSET y LAG. Anota la asignación en
el registro de asignaciones de la bitácora. Si CURRENT-OFFSET sale como `-`, espera unos segundos,
repite el segundo describe y anota si cambió.

#### Paso 5. Dos y después cuatro consumidores

Tiempo sugerido 6 min

**Para qué sirve.** Sumas consumidores al mismo grupo y miras cómo Kafka reparte las tres particiones
entre ellos.

**Predicción.** Anota cómo crees que se repartirán las particiones con dos consumidores y con cuatro.

**Ventana 3**, con la Ventana 2 todavía abierta

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
```

**Ventana 1.** Espera unos segundos y ejecuta

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose
```

Anota la asignación de cada consumidor. Después levanta dos consumidores más.

**Ventana 4**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
```

**Ventana 5**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion --from-beginning
```

**Ventana 1.** Espera unos segundos y ejecuta

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** El primer describe debe mostrar cuatro consumidores. Anota `#PARTITIONS` y
`CURRENT-ASSIGNMENT` de cada uno. Los consumidores nuevos no imprimen nada al arrancar, porque no hay
pagos nuevos que leer. Deja las cuatro ventanas abiertas.

#### Paso 6. Publicar con los cuatro consumidores conectados

Tiempo sugerido 5 min

**Para qué sirve.** Publicas un pago nuevo por cuenta mientras los cuatro consumidores escuchan. Así ves
en pantalla qué consumidor recibe cada cuenta.

**Predicción.** Anota qué ventana crees que mostrará los pagos de cada cuenta y si alguna ventana no
mostrará nada.

**Ventana 1**

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-durante-r5.txt
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion --members --verbose
```

**Qué observar.** Mira las Ventanas 2, 3, 4 y 5 sin tocarlas. Anota qué cuentas aparecen en cada una.
Después busca en el describe el consumidor que no tiene partición asignada. Los CONSUMER-ID no dicen el
número de ventana, así que relaciónalo con la ventana que no mostró pagos. Anota cuál fue. No siempre es
el último que arrancaste.

#### Paso 7. Detener el grupo y medir el lag

Tiempo sugerido 5 min

**Para qué sirve.** Detienes los cuatro consumidores, publicas más pagos con el grupo detenido y mides
cuánto le falta por leer al grupo.

**Predicción.** Abre `datos/act02-con-clave-tarde.txt` en tu editor. Anota qué lag crees que tendrá cada
partición después de publicarlo.

**Ventanas 2, 3, 4 y 5.** Presiona Ctrl+C en cada una. En Git Bash sobre Windows es la misma tecla.
Al cerrar, cada consumidor imprime una línea con esta forma

```
Processed a total of ... messages
```

Anota el número de cada ventana.

**Ventana 1**

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act02-con-clave-tarde.txt
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** El describe empieza con `Consumer group 'liquidacion' has no active members.` y sigue
con una tabla de esta forma

```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion     pagos-act02     ...        ...             ...             ...             -               -               -
```

Anota CURRENT-OFFSET, LOG-END-OFFSET y LAG de las tres particiones en la tabla de lag de la bitácora.

#### Paso 8. Intentar reposicionar con un consumidor conectado

Tiempo sugerido 4 min

**Para qué sirve.** Levantas un consumidor del grupo, esta vez sin `--from-beginning`, y con él
conectado intentas llevar el grupo al principio del topic.

**Predicción.** Anota qué crees que leerá este consumidor y si crees que el reposicionamiento funcionará
con él conectado.

**Ventana 2**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
```

Déjalo abierto y espera unos diez segundos.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --execute
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** Lee completa la salida del reposicionamiento. No basta con que el comando termine sin
quejarse en la terminal. Después revisa en el describe si CURRENT-OFFSET cambió respecto del paso 7.
Anota qué pagos mostró la Ventana 2.

#### Paso 9. Reposicionar con el grupo detenido

Tiempo sugerido 6 min

**Para qué sirve.** Detienes el consumidor, revisas qué haría el reposicionamiento sin aplicarlo y
después lo aplicas.

**Predicción.** Anota en qué posición crees que quedará cada partición y qué lag tendrá el grupo después
de reposicionar.

**Ventana 2.** Presiona Ctrl+C y anota el número de la línea `Processed a total of ... messages`.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --dry-run
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group liquidacion --topic pagos-act02 --to-earliest --execute
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** `--dry-run` y `--execute` muestran una tabla con esta forma

```
GROUP           TOPIC           PARTITION  NEW-OFFSET
liquidacion     pagos-act02     ...        ...
```

`--dry-run` solo muestra lo que haría. Compara el describe que sigue a `--dry-run` con el que sigue a
`--execute`. Anota los dos en la tabla de lag de la bitácora como evidencia del reposicionamiento.

#### Paso 10. Reprocesar

Tiempo sugerido 4 min

**Para qué sirve.** Levantas otra vez un consumidor del grupo, sin `--from-beginning`, para ver qué lee
después de reposicionar.

**Predicción.** Anota cuántos pagos crees que leerá y qué lag crees que quedará al detenerlo.

**Ventana 2**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act02 --group liquidacion
```

Espera a que deje de imprimir y presiona Ctrl+C. Anota el número de la línea
`Processed a total of ... messages`.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion
```

**Qué observar.** Anota CURRENT-OFFSET y LAG de las tres particiones. Compara la cantidad de pagos leídos
con los que publicaste en total en los pasos 1, 6 y 7.

#### Paso 11. Calcular el throughput pico

Tiempo sugerido 5 min

**Para qué sirve.** Antes de decidir cuántas particiones necesita un topic hay que saber cuánto tráfico
recibe en su peor momento. Este cálculo lo usas en ACT-04.

**Predicción.** Anota a ojo cuántos MB por segundo crees que mueve el escenario antes de calcularlo.

Abre `datos/act02-trafico.txt` en tu editor. Tiene los pagos por segundo en hora pico y el tamaño medio
de un pago. No hay comando para este paso. Haz el cálculo en la tabla de throughput de la bitácora.

**Qué observar.** Calcula el throughput pico en mensajes por segundo y en bytes por segundo, y conviértelo
a MB por segundo. Anota cuántos bytes tomaste como un MB, porque el resultado cambia según el valor que
uses. Deja escritas las operaciones, no solo el resultado.

### Tarea 3. Revisar el avance

Tiempo sugerido 2 min

Detén con Ctrl+C cualquier consumidor que siga abierto. En la Ventana 1 ejecuta

```
bash practicas/ACT-02-claves-particiones-grupos/verificar.sh
```

El script solo revisa, no cambia nada. Cada punto cumplido sale con `[OK]` y la práctica está completa
cuando la última línea dice `[OK] ACT-02 completa`. Un punto pendiente sale con `[ERROR]` y una línea
`Pista` que dice qué falta. La pista nombra los pasos como R1, R3, R4 y así. R1 a R5 son los pasos 1 a 5
de esta guía, R5b es el paso 6, R6 es el paso 7, R7 es el paso 8, R8 es el paso 9 y R9 es el paso 10.
Puedes ejecutarlo las veces que quieras. El cálculo del paso 11 no lo revisa el script.

### Tarea 4. Bitácora

Tiempo sugerido 5 min para responder las preguntas

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Eventos en cada partición | | |
| 2. Orden de las líneas y orden por cuenta | | |
| 3. Reparto de los pagos sin clave | | |
| 4. Particiones de un consumidor solo | | |
| 5. Reparto con dos y con cuatro consumidores | | |
| 6. Ventana que no muestra pagos | | |
| 7. Lag de cada partición | | |
| 8. Lo que lee el consumidor y si el reposicionamiento funciona | | |
| 9. Posición y lag después de reposicionar | | |
| 10. Pagos leídos al reprocesar | | |
| 11. MB por segundo a ojo | | |

**Cuentas y particiones, pasos 1 y 2**

| Cuenta | Partición que predije | Partición observada | Secuencias en orden |
|---|---|---|---|
| CTA-1001 | | | |
| CTA-1002 | | | |
| CTA-1003 | | | |
| CTA-1004 | | | |
| CTA-1010 | | | |

**Tramos sin clave, paso 3**

| Tramo | Partición | Orden desde | Orden hasta | Pagos |
|---|---|---|---|---|
| 1 | | | | |
| 2 | | | | |
| 3 | | | | |
| 4 | | | | |
| 5 | | | | |

Agrega filas si te salen más tramos.

**Registro de asignaciones, pasos 4, 5 y 6**

| Escenario | Ventana 2 | Ventana 3 | Ventana 4 | Ventana 5 |
|---|---|---|---|---|
| Un consumidor | | | | |
| Dos consumidores | | | | |
| Cuatro consumidores | | | | |
| Cuentas que mostró cada ventana en el paso 6 | | | | |

**Lag del grupo liquidacion**

| Momento | Partición 0 CURRENT-OFFSET y LAG | Partición 1 CURRENT-OFFSET y LAG | Partición 2 CURRENT-OFFSET y LAG |
|---|---|---|---|
| Paso 7, grupo detenido | | | |
| Paso 8, intento con consumidor conectado | | | |
| Paso 9, después de --dry-run | | | |
| Paso 9, después de --execute | | | |
| Paso 10, después de reprocesar | | | |

**Throughput pico, paso 11**

| Dato | Valor | Operación |
|---|---|---|
| Pagos por segundo en hora pico | | |
| Tamaño medio de un pago en bytes | | |
| Throughput pico en mensajes/s | | |
| Throughput pico en bytes/s | | |
| Bytes que tomaste como un MB | | |
| Throughput pico en MB/s | | |

**Salidas de la CLI.** Pega aquí las salidas de los pasos 1, 2, 3, 5, 6, 7, 8, 9 y 10.

**Preguntas**

1. ¿Por qué todos los pagos de una cuenta quedaron en una sola partición y en orden, si las líneas del
   paso 2 no salieron en el orden del archivo?
2. ¿Por qué los pagos sin clave del paso 3 quedaron en tramos y no uno en cada partición por turno?
3. ¿Por qué el cuarto consumidor no recibió particiones? ¿Qué pasaría con cinco consumidores?
4. ¿Por qué falló o funcionó el reposicionamiento en el paso 8, y qué cambió en el paso 9?
5. ¿Qué leyó el consumidor del paso 10 y por qué? ¿Qué significa eso para una aplicación que procesa
   pagos?
6. Explica con tus palabras cómo pasaste de pagos por segundo y tamaño medio a MB por segundo.

### Si te atrasas

Si no alcanzas a terminar, detén con Ctrl+C los consumidores que sigan abiertos y deja la práctica en
su estado final con

```
bash practicas/ACT-02-claves-particiones-grupos/restaurar.sh
```

Borra los topics y los grupos de ACT-02 y hace de nuevo la práctica sin tu intervención. Mientras avanza
muestra líneas `[INFO]` como `Creando el topic pagos-act02 con 3 particiones` o
`Reposicionando liquidacion al principio y reprocesando todo`. Cuando la última línea diga
`[OK] ACT-02 restaurada en su estado final`, sigue con ACT-03 desde su sección Antes de empezar.
El script no hace el cálculo del paso 11. Ese lo necesitas para ACT-04, así que complétalo en la
bitácora aunque te atrases.

### Resultado esperado
**Criterio de logro.** Los eventos de una cuenta permanecen ordenados en una partición, y se explica la distribución por lotes sin clave, por qué el cuarto consumidor no recibe particiones y el reproceso tras reposicionar. El cálculo convierte correctamente mensajes/s y tamaño medio en volumen de datos por segundo.

Al ejecutar `bash practicas/ACT-02-claves-particiones-grupos/verificar.sh`, la última línea dice `[OK] ACT-02 completa`.
