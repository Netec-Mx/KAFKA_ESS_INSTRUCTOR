# Práctica 6. Publicar desde un sistema legado por HTTP

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Publicar eventos desde un sistema sin cliente Kafka mediante el HTTP Bridge de Strimzi.

Un sistema de pagos legado, simulado con un script que solo puede hacer llamadas HTTP, debe informar los pagos que registra. El participante los publica en el topic de pagos a través del HTTP Bridge, con la clave en formato de texto, comprueba con la CLI que llegan con su clave y verifica que el consumidor .NET, con los ajustes de ACT-05, los procesa junto con los del productor .NET.

- **Entregable.** Llamadas HTTP utilizadas, salidas de la CLI y del consumidor y una explicación breve del recorrido.

## Objetivo Visual 
![Diagrama de la práctica 6. El sistema legado publica por HTTP en el HTTP Bridge, que escribe en pagos-act06, y el consumidor .NET de saldos procesa esos pagos junto con los del productor .NET](images/practica06.png)

## Duración aproximada:
- 25 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-06 |
| Carpeta de la práctica | `practicas/ACT-06-legado-por-http` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 2 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| HTTP Bridge | `http://127.0.0.1:32180` |
| Topics | `pagos-act06`, `pagos-act06-prueba`, `pagos-act06-errores` |
| Grupos de consumidores | `saldos-act06`, `lectura-act06` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está. Los comandos `curl` son largos.
  Cópialos enteros, con todas sus comillas y barras.
- En esta práctica usas dos ventanas de Git Bash, las dos en la carpeta raíz del repositorio.
  La **Ventana 1** es para los topics, el productor .NET, las llamadas HTTP, el sistema legado y las
  consultas. La **Ventana 2** es para el consumidor .NET de saldos.
- El sistema legado es el script `practicas/ACT-06-legado-por-http/legado.sh`. Solo usa `curl`, es decir,
  llamadas HTTP al HTTP Bridge en `http://127.0.0.1:32180`. No tiene cliente Kafka.

### Tarea 1. Antes de empezar

Tiempo sugerido 2 min

Esta práctica usa el consumidor de saldos de ACT-05, con los dos puntos de `Procesador.cs` que
completaste allí. Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-06-legado-por-http/preparar.sh
```

El script comprueba que Kafka y el Bridge responden, que el consumidor de ACT-05 está completo, compila
el productor y el consumidor y borra lo que haya quedado de una corrida anterior de ACT-06. Para seguir,
la última línea debe empezar con `[OK] ACT-06 en su punto de partida`. Si ves una línea con `[ERROR]`,
lee la pista que la acompaña, corrige lo que indica y vuelve a ejecutarlo.

Si ACT-05 quedó incompleta, el script se detiene con un `[ERROR]` que dice qué punto de `Procesador.cs`
falta completar. En ese caso ejecuta en la Ventana 1

```
bash practicas/ACT-05-fallas-sin-perder-pagos/restaurar.sh
```

Ese script guarda tu versión de `Procesador.cs` en
`practicas/ACT-05-fallas-sin-perder-pagos/mi-procesador-anterior.txt`, pone la versión completa, compila
y rehace ACT-05 sin tu intervención. También borra lo que hiciste en ACT-05. Cuando la última línea diga
`[OK] ACT-05 restaurada en su estado final`, vuelve a ejecutar el `preparar.sh` de ACT-06.

### Tarea 2. Pasos

#### Paso 1. Publicar los pagos del productor .NET

Tiempo sugerido 3 min

**Para qué sirve.** Creas el topic de pagos y el de errores, copias las plantillas de configuración y
publicas los pagos del productor .NET. Son los pagos que el consumidor procesará junto con los del
sistema legado.

Después de copiar las plantillas, abre en tu editor `practicas/ACT-06-legado-por-http/mi-productor.json`
y `practicas/ACT-06-legado-por-http/mi-consumidor.json`. En el productor fíjate en el particionador y en
`Semilla`, que fija los Id y los montos de los pagos. En el consumidor busca los ajustes que usaste en
ACT-05, la confirmación de offsets y cada cuántos eventos se confirma. No cambies nada.

**Predicción.** Anota en qué partición crees que caerá cada cuenta y si todos los pagos de una misma
cuenta irán a la misma partición.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06 --partitions 3 --replication-factor 1
```

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-errores --partitions 3 --replication-factor 1
```

```
cp practicas/ACT-06-legado-por-http/plantillas/productor.json practicas/ACT-06-legado-por-http/mi-productor.json
```

```
cp practicas/ACT-06-legado-por-http/plantillas/consumidor.json practicas/ACT-06-legado-por-http/mi-consumidor.json
```

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-06-legado-por-http/mi-productor.json
```

**Qué observar.** Cada `kafka-topics.sh` responde `Created topic ...` con el nombre del topic. Los `cp`
no imprimen nada. El productor imprime una línea por pago entregado, con esta forma

```
[INFO] Publicando 9 pagos en el topic pagos-act06 por 127.0.0.1:32100
[INFO] Id y montos fijados con la semilla 2026
[OK] Entregado cuenta=... partición=... offset=...
[OK] ... pagos entregados
```

Anota en la bitácora la partición de cada cuenta.

#### Paso 2. Publicar un pago de prueba por HTTP en formato text

Tiempo sugerido 3 min

**Para qué sirve.** Antes de usar el sistema legado, haces tú mismo la llamada HTTP que él hace. La
llamada va a un topic aparte, `pagos-act06-prueba`, para que el pago de prueba no llegue al consumidor de
saldos. La llamada tiene tres partes. La dirección termina en el nombre del topic. El encabezado
`Content-Type` dice el formato, aquí `application/vnd.kafka.text.v2+json`, en el que la clave y el valor
van como texto. El cuerpo lleva una lista `records` con la clave, la cuenta `CTA-1001`, y el valor, el
JSON del pago escrito como texto. Por eso cada comilla del pago va con una barra antes.

**Predicción.** Anota qué crees que responderá el Bridge y si crees que `CTA-1001` caerá en la misma
partición que en el paso 1.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act06-prueba --partitions 3 --replication-factor 1
```

```
curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.text.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
```

**Qué observar.** El topic responde `Created topic pagos-act06-prueba.` El Bridge responde con una línea
con esta forma

```
{"offsets":[{"partition":...,"offset":...}]}
```

Si en lugar de eso la respuesta trae `error_code`, revisa que creaste el topic y que copiaste el comando
completo. Copia en la bitácora la llamada y la respuesta, y compara la partición con la del paso 1.

#### Paso 3. Comparar con el formato json

Tiempo sugerido 4 min

**Para qué sirve.** Envías el mismo pago con otro formato, `application/vnd.kafka.json.v2+json`, y lees
con la CLI cómo quedó guardado cada uno. Así ves qué cambia en Kafka según el formato que elige quien
llama al Bridge.

**Predicción.** Anota si crees que el formato json cambia la partición de `CTA-1001` y cómo crees que
quedará guardada la clave en cada formato.

**Ventana 1**

```
curl -s -X POST http://127.0.0.1:32180/topics/pagos-act06-prueba -H 'Content-Type: application/vnd.kafka.json.v2+json' -d '{"records":[{"key":"CTA-1001","value":"{\"id\":\"a0600000-0000-4000-8000-000000000099\",\"cuenta\":\"CTA-1001\",\"monto\":1000.00,\"moneda\":\"COP\",\"fecha\":\"2026-11-27T13:00:00-05:00\"}"}]}'
```

Anota la partición que devuelve el Bridge. Está en la respuesta, en el número que sigue a
`"partition"`. Después lees cada pago desde su partición. Cada lectura termina sola.

En el primer comando cambia `<partición de la respuesta>` por la partición que devolvió el Bridge en el
paso 2, el pago en formato text. Borra también los signos `<` y `>`, para que quede solo el número.

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition <partición de la respuesta> --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
```

En el segundo cambia `<partición de la respuesta>` por la partición que devolvió el Bridge en este paso,
el pago en formato json.

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06-prueba --partition <partición de la respuesta> --offset earliest --max-messages 1 --timeout-ms 20000 --formatter-property print.partition=true --formatter-property print.key=true
```

**Qué observar.** El Bridge responde con la misma forma que en el paso 2. Cada lectura muestra la
partición, la clave y el valor separados por tabulaciones, y al final una línea
`Processed a total of ... messages`. Compara las dos lecturas carácter por carácter. Fíjate en la clave
y en las comillas y barras del valor. Si una lectura no muestra ningún pago, revisa que pusiste la
partición de la respuesta que corresponde. Copia las dos salidas en la bitácora.

#### Paso 4. Publicar desde el sistema legado

Tiempo sugerido 3 min

**Para qué sirve.** El sistema legado lee sus pagos de `datos/act06-legado.txt` y publica cada uno con
una llamada HTTP como la del paso 2, en formato text. Cada línea del archivo tiene la clave, una barra
vertical `|` y el JSON del pago. Puedes abrir `practicas/ACT-06-legado-por-http/legado.sh` en tu editor
para ver la llamada que arma. El script mira el cuerpo de cada respuesta y no solo el código HTTP, porque
el Bridge puede responder 200 con un error adentro.

**Predicción.** Anota en qué partición crees que caerá cada cuenta enviada por el legado, comparada con
la del productor .NET del paso 1.

**Ventana 1**

```
head -2 datos/act06-legado.txt
```

```
bash practicas/ACT-06-legado-por-http/legado.sh pagos-act06
```

**Qué observar.** `head` muestra las dos primeras líneas del archivo. El legado imprime una línea por
pago y una línea final, con esta forma

```
[OK] CTA-.... partición=... offset=...
[OK] ... pagos publicados en pagos-act06 por http://127.0.0.1:32180
```

Si una línea empieza con `[ERROR]`, el script dice si el Bridge no responde o si respondió con error, y
cuántos pagos alcanzó a publicar. Anota la partición de cada cuenta y compárala con la del paso 1.

#### Paso 5. Leer el topic con la CLI

Tiempo sugerido 3 min

**Para qué sirve.** Lees todo el topic `pagos-act06` con la partición, el offset y la clave de cada
evento, para comprobar que los pagos llegados por HTTP tienen su clave. El grupo `lectura-act06` no
confirma offsets, así que puedes repetir la lectura.

**Predicción.** Anota cuántos eventos crees que leerás y cómo crees que quedan ordenados los del
productor .NET y los del legado dentro de cada partición.

**Ventana 1**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act06 --group lectura-act06 --from-beginning --command-property enable.auto.commit=false --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true --max-messages 15 --timeout-ms 20000
```

**Qué observar.** La lectura termina sola. Cada línea tiene esta forma

```
Partition:...	Offset:...	...	{"id":"...","cuenta":"...","monto":...,"moneda":"COP","fecha":"..."}
```

Al final aparece `Processed a total of ... messages`. Los pagos del legado se reconocen por el Id que
empieza con `a0600000`. Revisa que cada uno tenga su clave sin comillas y que la clave coincida con la
cuenta del pago. Copia la salida en la bitácora.

#### Paso 6. Procesar con el consumidor .NET

Tiempo sugerido 4 min

**Para qué sirve.** El consumidor de saldos de ACT-05, con `mi-consumidor.json`, lee el topic y suma
cada pago al saldo de su cuenta en `practicas/ACT-06-legado-por-http/mi-saldos.json`. No distingue si el
pago vino del productor .NET o del legado. Después revisas los saldos, la posición del grupo y los
comparas con la suma de los dos archivos de datos.

**Predicción.** Anota cuántos pagos crees que aplicará el consumidor, cuántas confirmaciones verás y qué
lag crees que quedará en el grupo `saldos-act06`.

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-06-legado-por-http/mi-consumidor.json
```

Espera a que deje de imprimir y presiona Ctrl+C para detenerlo. En Git Bash sobre Windows es la misma
tecla. La salida tiene esta forma

```
[INFO] Leyendo el topic pagos-act06 con el grupo saldos-act06. Pagos ya aplicados en el libro, .... Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones ...
[OK] partición=... offset=... id=... cuenta=... monto=... saldo=...
[INFO] Confirmado partición=... offset=...
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones ...
[OK] Consumidor cerrado
```

**Ventana 1**, con el consumidor ya detenido

```
head -5 practicas/ACT-06-legado-por-http/mi-saldos.json
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act06
```

```
{ awk '{print $2, $3}' datos/act06-productor.txt; awk -F'"' '{print $8, substr($11,2)+0}' datos/act06-legado.txt; } | awk '{s[$1]+=$2} END {for (c in s) printf "%s %.2f\n", c, s[c]}' | sort
```

**Qué observar.** `head` muestra el inicio del libro de saldos, con esta forma

```
{
  "saldos": {
    "CTA-1001": ...,
    "CTA-1002": ...,
    "CTA-1010": ...
```

El describe empieza con `Consumer group 'saldos-act06' has no active members.` y sigue con una línea por
partición, con esta forma

```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act06    pagos-act06     ...        ...             ...             ...             -               -               -
```

El último comando suma por cuenta los montos de `datos/act06-productor.txt` y `datos/act06-legado.txt`,
sin leer Kafka. Muestra una línea por cuenta con esta forma

```
CTA-.... ...
```

Compara esos totales con los saldos de `mi-saldos.json`. Anota en la bitácora los saldos, CURRENT-OFFSET
y LAG de cada partición.

### Tarea 3. Revisar el avance

Tiempo sugerido 1 min

En la Ventana 1 ejecuta

```
bash practicas/ACT-06-legado-por-http/verificar.sh
```

El script solo revisa, no cambia nada. Cada punto cumplido sale con `[OK]` y la práctica está completa
cuando la última línea dice `[OK] ACT-06 completa`. Un punto pendiente sale con `[ERROR]` y una línea
`Pista` que dice qué falta. Cuando la pista nombra R1 a R6, se refiere a los pasos 1 a 6 de esta guía.
Puedes ejecutarlo las veces que quieras.

### Tarea 4. Bitácora

Tiempo sugerido 2 min para completar la explicación del recorrido

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Partición de cada cuenta con el productor .NET | | |
| 2. Respuesta del Bridge y partición de CTA-1001 en formato text | | |
| 3. Partición de CTA-1001 en formato json | | |
| 3. Clave guardada en cada formato | | |
| 4. Partición de cada cuenta enviada por el legado | | |
| 5. Eventos leídos y orden dentro de cada partición | | |
| 6. Pagos aplicados y confirmaciones | | |
| 6. Lag del grupo saldos-act06 | | |

**Partición de cada cuenta**

| Cuenta | Productor .NET, paso 1 | Legado por HTTP, paso 4 |
|---|---|---|
| CTA-1001 | | |
| CTA-1002 | | |
| CTA-1010 | | |

**Saldos al final, paso 6**

| Cuenta | Saldo en mi-saldos.json | Suma de los dos archivos de datos |
|---|---|---|
| CTA-1001 | | |
| CTA-1002 | | |
| CTA-1010 | | |

**Llamadas HTTP utilizadas.** Pega aquí las dos llamadas `curl` de los pasos 2 y 3 con la respuesta del
Bridge a cada una.

**Salidas de la CLI y del consumidor.** Pega aquí las salidas de los pasos 3, 4, 5 y 6.

**Preguntas**

1. ¿Qué diferencia viste entre el formato text y el formato json en la clave, en el valor y en la
   partición? ¿Qué le pasaría al orden de los pagos de una cuenta si el legado usara el formato json?
2. ¿Por qué el productor .NET y el legado por HTTP dejan los pagos de una misma cuenta en la misma
   partición? Apóyate en la configuración de `mi-productor.json` y en las salidas de los pasos 1 y 4.
3. Explica en pocas líneas el recorrido de un pago del legado, desde la línea de `datos/act06-legado.txt`
   hasta el saldo en `mi-saldos.json`, nombrando el Bridge, el topic y el consumidor.

### Si te atrasas

Si no alcanzas a terminar, deja la práctica en su estado final con

```
bash practicas/ACT-06-legado-por-http/restaurar.sh
```

Borra lo que hiciste en ACT-06 y lo hace de nuevo sin tu intervención. Copia las plantillas, crea los
topics, publica los pagos del productor .NET, envía el pago de prueba en los dos formatos, ejecuta el
legado y deja que el consumidor procese todo. Necesita el consumidor de ACT-05 completo. Si se detiene por
eso, ejecuta antes el `restaurar.sh` de ACT-05 como se explica en Antes de empezar. Cuando la última línea
diga `[OK] ACT-06 restaurada en su estado final`, puedes revisar las salidas con los comandos de la
Ventana 1 de los pasos 5 y 6 y completar la bitácora. ACT-06 es la última práctica del curso.

### Resultado esperado
**Criterio de logro.** Los pagos publicados por HTTP llegan al topic con su clave y el consumidor .NET los procesa.

Al ejecutar `bash practicas/ACT-06-legado-por-http/verificar.sh`, la última línea dice `[OK] ACT-06 completa`.
