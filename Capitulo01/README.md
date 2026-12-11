# Práctica 1. Recorrer el registro de eventos con la CLI

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Explicar el paradigma de Kafka (registro inmutable, retención, relectura y desacople) y distinguirlo de una cola tradicional.

El participante crea un topic de pagos, publica una serie de eventos con el productor de consola y los lee con dos consumidores de consola, cada uno con su propio grupo. Comprueba que ambos reciben todos los eventos, detiene uno, publica más eventos y verifica que al volver retoma donde quedó. Por último relee el topic desde el inicio y contrasta lo observado con lo que habría ocurrido en una cola tradicional.

- **Entregable.** Bitácora con las predicciones previas, las salidas de la CLI y una explicación de tres diferencias entre Kafka y una cola tradicional basadas en lo observado.

## Objetivo Visual 
![Diagrama de la práctica 1. Un productor de consola publica en el topic pagos-act01 y tres consumidores de consola, de los grupos contabilidad, antifraude y auditoria, leen los mismos eventos](images/practica01.png)

## Duración aproximada:
- 45 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-01 |
| Carpeta de la práctica | `practicas/ACT-01-registro-de-eventos` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 3 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| Topics | `pagos-act01` |
| Grupos de consumidores | `contabilidad`, `antifraude`, `auditoria` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está.
- En esta práctica usas tres ventanas de Git Bash, todas en la carpeta raíz del repositorio.
  La **Ventana 1** es para el topic, el productor y las consultas. La **Ventana 2** es para el consumidor
  del grupo contabilidad. La **Ventana 3** es para los consumidores de antifraude y auditoria.

### Tarea 1. Antes de empezar

Tiempo sugerido 3 min

Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-01-registro-de-eventos/preparar.sh
```

Para seguir, la última línea debe empezar con `[OK] ACT-01 en su punto de partida`. Si ves una línea
con `[ERROR]`, lee la pista que la acompaña, corrige lo que indica y vuelve a ejecutarlo.

### Tarea 2. Pasos

#### Paso 1. Crear el topic

Tiempo sugerido 3 min

**Para qué sirve.** El topic es el registro donde quedan los pagos. Lo creas con tres particiones y
después lo describes para ver cómo quedó.

**Predicción.** Anota cuántas particiones crees que mostrará la descripción y qué crees que es una
partición.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act01 --partitions 3 --replication-factor 1
```

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --describe --topic pagos-act01
```

**Qué observar.** El primer comando responde `Created topic pagos-act01.` El segundo muestra una línea
general y una línea por partición, con esta forma

```
Topic: pagos-act01	TopicId: ...	PartitionCount: ...	ReplicationFactor: 1	Configs: ...
	Topic: pagos-act01	Partition: ...	Leader: ...	Replicas: ...	Isr: ...	Elr: 	LastKnownElr: 
```

Anota en la bitácora cuántas particiones tiene el topic.

#### Paso 2. Publicar los primeros pagos

Tiempo sugerido 4 min

**Para qué sirve.** El productor de consola lee el archivo `datos/act01-pagos.txt` y publica cada línea
como un evento. Después consultas cuántos eventos quedaron en cada partición.

**Predicción.** Abre `datos/act01-pagos.txt` en tu editor y cuenta los pagos. Anota cuántos eventos
crees que quedarán en cada una de las tres particiones.

**Ventana 1**

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos.txt
```

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01
```

**Qué observar.** El productor no imprime nada cuando todo sale bien. La consulta muestra una línea por
partición, con esta forma

```
pagos-act01:0:...
pagos-act01:1:...
pagos-act01:2:...
```

El último número es el offset siguiente de esa partición, que aquí coincide con la cantidad de eventos
que tiene. Anota los tres valores y compáralos con tu predicción. Los eventos se publicaron sin clave.
Anota qué crees que decidió la partición de cada uno.

#### Paso 3. Leer con dos grupos distintos

Tiempo sugerido 5 min

**Para qué sirve.** Dos consumidores leen el mismo topic, cada uno con su propio grupo. Un grupo
representa a una aplicación que lleva su propia posición de lectura.

**Predicción.** Anota cuántos eventos crees que verá cada consumidor y si crees que el segundo verá
menos porque el primero ya los leyó.

**Ventana 2**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group contabilidad --from-beginning
```

**Ventana 3**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude --from-beginning
```

**Qué observar.** Cada consumidor imprime un pago por línea y se queda esperando más. No lo cierres.
Cada línea tiene esta forma

```
{"id":"...","cuenta":"...","monto":...,"moneda":"COP","fecha":"..."}
```

Copia en la bitácora lo que muestra cada ventana y compara las dos.

#### Paso 4. Detener antifraude y publicar más pagos

Tiempo sugerido 5 min

**Para qué sirve.** Detienes uno de los consumidores y publicas pagos nuevos mientras está detenido.
El otro sigue conectado y te muestra qué pasa en tiempo real.

**Predicción.** Anota qué crees que verá contabilidad cuando lleguen los pagos nuevos, y qué crees que
le pasa a antifraude con los pagos que se publican mientras está detenido.

**Ventana 3.** Presiona Ctrl+C para detener antifraude. En Git Bash sobre Windows es la misma tecla.
Al cerrar, el consumidor imprime una línea con esta forma

```
Processed a total of ... messages
```

**Ventana 1**

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 < datos/act01-pagos-tarde.txt
```

**Qué observar.** Mira la Ventana 2 sin tocarla. Anota cuántas líneas nuevas aparecen en contabilidad
y cuánto tardan en aparecer. Deja contabilidad abierto.

#### Paso 5. Volver a levantar antifraude

Tiempo sugerido 5 min

**Para qué sirve.** Levantas de nuevo el consumidor de antifraude, esta vez sin `--from-beginning`, para
ver desde dónde retoma su grupo.

**Predicción.** Anota cuántos eventos crees que recibirá antifraude y cuáles.

**Ventana 3**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group antifraude
```

**Qué observar.** Espera unos segundos a que deje de imprimir y presiona Ctrl+C. Anota cuántas líneas
recibió, cuáles fueron y el número de la línea `Processed a total of ... messages`. Compara con lo que
publicaste en el paso 4.

#### Paso 6. Releer contabilidad con --from-beginning

Tiempo sugerido 5 min

**Para qué sirve.** Compruebas si `--from-beginning` sirve para releer con un grupo que ya leyó.
Después miras la posición que el grupo tiene guardada.

**Predicción.** Anota si crees que contabilidad volverá a mostrar los pagos desde el primero.

**Ventana 2.** Presiona Ctrl+C para detener contabilidad y anota el número de la línea
`Processed a total of ... messages`. Después ejecuta

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group contabilidad --from-beginning
```

Espera unos diez segundos sin cerrarlo y anota cuántas líneas muestra.

**Ventana 1**, con contabilidad todavía abierto en la Ventana 2

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group contabilidad
```

**Qué observar.** El describe muestra una línea por partición, con esta forma

```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
contabilidad    pagos-act01     ...        ...             ...             ...             ...             ...             ...
```

CURRENT-OFFSET es la posición que el grupo tiene confirmada en esa partición. LOG-END-OFFSET es el final
de la partición. LAG es la diferencia. Anota los valores de las tres particiones. Después presiona
Ctrl+C en la Ventana 2.

#### Paso 7. Releer todo con un grupo nuevo

Tiempo sugerido 5 min

**Para qué sirve.** Un grupo que nunca ha leído no tiene posición guardada. Con `--from-beginning`
empieza por el primer evento de cada partición.

**Predicción.** Anota cuántos eventos crees que leerá el grupo auditoria.

**Ventana 3**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act01 --group auditoria --from-beginning
```

**Qué observar.** Espera a que deje de imprimir y presiona Ctrl+C. Anota el número de la línea
`Processed a total of ... messages` y compáralo con los pagos que publicaste en total.

#### Paso 8. Revisar los tres grupos

Tiempo sugerido 3 min

**Para qué sirve.** Con todos los consumidores detenidos, revisas la posición y el lag que dejó cada
grupo.

**Predicción.** Anota qué lag crees que tendrá cada grupo.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group contabilidad
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group antifraude
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group auditoria
```

**Qué observar.** Cada describe empieza con una línea como `Consumer group '...' has no active members.`
y sigue con la tabla del paso 6. Anota CURRENT-OFFSET y LAG de cada grupo en la bitácora.

### Tarea 3. Revisar el avance

Tiempo sugerido 2 min

En la Ventana 1 ejecuta

```
bash practicas/ACT-01-registro-de-eventos/verificar.sh
```

El script solo revisa, no cambia nada. Cada punto cumplido sale con `[OK]` y la práctica está completa
cuando la última línea dice `[OK] ACT-01 completa`. Un punto pendiente sale con `[ERROR]` y una línea
`Pista` que dice qué paso falta. Puedes ejecutarlo las veces que quieras.

### Tarea 4. Bitácora

Tiempo sugerido 5 min para completar las diferencias con una cola tradicional

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Particiones del topic | | |
| 2. Eventos en cada partición | | |
| 3. Eventos que ve contabilidad | | |
| 3. Eventos que ve antifraude | | |
| 4. Lo que ve contabilidad con los pagos nuevos | | |
| 5. Eventos que recibe antifraude al volver | | |
| 6. Lo que muestra contabilidad con --from-beginning | | |
| 7. Eventos que lee auditoria | | |
| 8. Lag de cada grupo | | |

**Posición de los grupos al final, paso 8**

| Grupo | Partición 0 CURRENT-OFFSET y LAG | Partición 1 CURRENT-OFFSET y LAG | Partición 2 CURRENT-OFFSET y LAG |
|---|---|---|---|
| contabilidad | | | |
| antifraude | | | |
| auditoria | | | |

**Salidas de la CLI.** Pega aquí las salidas de los pasos 2, 3, 5, 6, 7 y 8.

**Preguntas**

1. ¿Por qué antifraude no vio los pagos del paso 4 mientras estaba detenido, y qué recibió al volver?
2. ¿Por qué `--from-beginning` dio un resultado distinto en el paso 6 y en el paso 7?
3. Escribe tres diferencias entre Kafka y una cola tradicional. Apoya cada una en una salida que anotaste.

### Si te atrasas

Si no alcanzas a terminar, deja la práctica en su estado final con

```
bash practicas/ACT-01-registro-de-eventos/restaurar.sh
```

Borra lo que hiciste en ACT-01 y lo hace de nuevo sin tu intervención. Cuando la última línea diga
`[OK] ACT-01 restaurada en su estado final`, sigue con ACT-02 desde su sección Antes de empezar.

### Resultado esperado
**Criterio de logro.** Las salidas muestran los dos consumidores leyendo los mismos eventos, la reanudación del consumidor detenido y la relectura desde el inicio, y las diferencias se apoyan en esas salidas.

Al ejecutar `bash practicas/ACT-01-registro-de-eventos/verificar.sh`, la última línea dice `[OK] ACT-01 completa`.
