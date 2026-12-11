# Práctica 5. Provocar fallas en el consumidor sin perder pagos

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Diseñar un consumo que tolere fallas, duplicados y eventos inválidos sin perder pagos.

Con la confirmación automática de offsets desactivada, el participante interrumpe el consumidor de forma abrupta en medio de un lote y lo reinicia. Observa qué eventos se reprocesan y por qué, compara con la confirmación automática, que en .NET puede dar un evento por leído antes de procesarlo, y ajusta el procesamiento para que un duplicado no altere el resultado. Luego el productor publica, entre pagos válidos, algunos eventos con un formato incorrecto, y el participante modifica el consumidor para que registre cada evento inválido en un topic de errores y continúe con el siguiente.

- **Entregable.** Registro de los eventos procesados antes y después de la falla, comparación entre ambos modos de confirmación, el ajuste aplicado al procesamiento y las salidas de la CLI del topic principal y del topic de errores.

## Objetivo Visual 
![Diagrama de la práctica 5. El consumidor .NET de saldos lee pagos-act05, aplica cada pago una vez en mi-saldos.json y envía los eventos inválidos a pagos-act05-errores](images/practica05.png)

## Duración aproximada:
- 63 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-05 |
| Carpeta de la práctica | `practicas/ACT-05-fallas-sin-perder-pagos` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 2 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| Topics | `pagos-act05`, `pagos-act05-errores` |
| Grupos de consumidores | `saldos-act05` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está.
- En esta práctica usas dos ventanas de Git Bash, las dos en la carpeta raíz del repositorio.
  La **Ventana 1** es para los topics, el productor, las consultas, la compilación y la orden que mata
  el consumidor. La **Ventana 2** es solo para el consumidor de saldos.
- El consumidor guarda los saldos de cada cuenta en `practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json`.
  Ese archivo es el libro de saldos. El script `saldos.sh` lo compara con lo que debería dar según los
  archivos de datos.
- El código que modificas está en `practicas/ACT-05-fallas-sin-perder-pagos/ConsumidorSaldos/Procesador.cs`.
  Ábrelo en tu editor cuando el paso lo pida. No edites la carpeta `plantillas/`.

### Tarea 1. Antes de empezar

Tiempo sugerido 3 min

Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-05-fallas-sin-perder-pagos/preparar.sh
```

El script compila el consumidor de saldos y deja `Procesador.cs` en su versión inicial, con dos puntos
por completar. Si ya habías cambiado ese archivo, guarda tu versión en `mi-procesador-anterior.txt`
antes de volverlo al inicio. Por eso no lo ejecutes de nuevo a mitad de la práctica.

Para seguir, la última línea debe empezar con `[OK] ACT-05 en su punto de partida`. Si ves una línea
con `[ERROR]`, lee la pista que la acompaña, corrige lo que indica y vuelve a ejecutarlo.

### Tarea 2. Pasos

#### Paso 1. Crear los topics y publicar los pagos

Tiempo sugerido 5 min

**Para qué sirve.** Creas el topic de pagos y el topic de errores, copias la configuración del
consumidor y publicas los pagos con su cuenta como clave.

**Predicción.** Abre `datos/act05-pagos.txt` en tu editor. Cada línea tiene la clave, una barra
vertical y el pago. Anota cuántos pagos hay y cómo crees que se repartirán entre las tres particiones.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05 --partitions 3 --replication-factor 1
```

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05-errores --partitions 1 --replication-factor 1
```

```
cp practicas/ACT-05-fallas-sin-perder-pagos/plantillas/consumidor.json practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act05-pagos.txt
```

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05
```

**Qué observar.** Los dos primeros comandos responden `Created topic pagos-act05.` y
`Created topic pagos-act05-errores.` La copia y el productor no imprimen nada cuando todo sale bien.
La consulta muestra una línea por partición, con esta forma

```
pagos-act05:0:...
pagos-act05:1:...
pagos-act05:2:...
```

Abre `mi-consumidor.json` en tu editor. Anota el valor de `enable.auto.commit` y de `ConfirmarCada`.
Con esa configuración el consumidor confirma a mano cada cierto número de pagos procesados.

#### Paso 2. Matar el consumidor en medio de un lote

Tiempo sugerido 10 min

**Para qué sirve.** Matas el consumidor de golpe, sin dejarlo cerrar, cuando ya procesó pagos que
todavía no confirmó. Después lo reinicias y comparas el libro de saldos con lo esperado.

**Predicción.** Anota qué pagos crees que procesará el consumidor al reiniciar y si crees que el saldo
de alguna cuenta quedará distinto de lo esperado.

**Ventana 1.** Antes de arrancar el consumidor, deja escrita la orden que lo mata, sin presionar Enter.
Usa la que corresponde a tu equipo.

En macOS o Linux

```
pkill -9 -f ConsumidorSaldos.dll
```

En Git Bash sobre Windows

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*ConsumidorSaldos.dll*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

Cada pago demora una fracción de segundo, así que hay que actuar rápido. Espera la primera línea
`[INFO] Confirmado`. Cuando después de ella aparezcan una o dos líneas `[OK]` nuevas, y antes de que
salga la siguiente `[INFO] Confirmado`, presiona Enter en la Ventana 1. Así el consumidor muere entre
dos confirmaciones, con pagos procesados que todavía no confirmó. Muere sin imprimir nada más. Copia en la bitácora todas las líneas que alcanzó a mostrar.
Tienen esta forma

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, .... Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones ...
[OK] partición=... offset=... id=... cuenta=... monto=... saldo=...
[INFO] Confirmado partición=... offset=...
```

**Ventana 1.** Revisa lo que el grupo dejó confirmado.

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

El describe muestra una línea por partición con CURRENT-OFFSET, LOG-END-OFFSET y LAG. Un guion en
CURRENT-OFFSET significa que esa partición no tiene nada confirmado. Anota los valores y compáralos con
los offsets de las líneas `[OK]` que copiaste.

**Ventana 2.** Arranca de nuevo el consumidor.

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

Un consumidor que muere de golpe sigue en el grupo unos 10 segundos. Por eso el primer pago tarda en
aparecer. Espera. Cuando deje de imprimir, presiona Ctrl+C. En Git Bash sobre Windows es la misma
tecla. Ctrl+C cierra el consumidor de forma ordenada y termina con `[OK] Consumidor cerrado`. Anota el
número de pagos ya aplicados que dice la primera línea y los primeros offsets que procesa.

**Ventana 1**

```
bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

**Qué observar.** `saldos.sh` muestra una línea por cuenta y dos listas, con esta forma

```
cuenta           esperado           real     diferencia
CTA-...               ...            ...            ...
Pagos aplicados más de una vez, ...
Pagos sin aplicar, ...
```

Cuando una lista no está vacía, debajo aparecen el Id, la cuenta y el monto de cada pago. Anota en la
bitácora qué pagos se procesaron dos veces, si los hubo, y explica por qué con lo que anotaste del
describe. El último describe empieza con `Consumer group 'saldos-act05' has no active members.`

#### Paso 3. Repetir la falla con confirmación automática

Tiempo sugerido 12 min

**Para qué sirve.** Vuelves a leer desde el inicio con un libro vacío, ahora con confirmación
automática cada segundo y con cada pago demorando 8 segundos. Así ves qué confirma Kafka cuando la
aplicación todavía no termina de procesar.

**Predicción.** Anota si crees que esta vez se repetirá algún pago, si se perderá alguno o si los
saldos quedarán exactos.

**Ventana 1.** Borra el libro y reposiciona el grupo al inicio. El consumidor debe estar detenido.

```
rm practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute
```

La salida muestra una línea por partición con la columna NEW-OFFSET. Revisa que cada partición quedó en
`0`. Si el grupo todavía tiene un consumidor conectado, el reposicionamiento no se aplica.

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=8000
```

La segunda línea dice `[INFO] Confirmación automática`. Cada pago tarda 8 segundos en imprimirse.

**Ventana 1.** Mientras un pago está en curso, revisa el grupo.

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

Suma CURRENT-OFFSET de las tres particiones, contando un guion como cero, y compárala con la cantidad de
líneas `[OK]` de la Ventana 2. Repite el describe hasta que la suma sea mayor que las líneas `[OK]`. En
ese momento, y antes de que aparezca la siguiente línea `[OK]`, mata el consumidor con la orden de tu
equipo.

En macOS o Linux

```
pkill -9 -f ConsumidorSaldos.dll
```

En Git Bash sobre Windows

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*ConsumidorSaldos.dll*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

Si se imprime otra línea `[OK]` antes de que alcances a matarlo, no reinicies nada. Repite el describe
con el pago siguiente. Copia en la bitácora lo que mostró la Ventana 2 y el último describe.

**Ventana 2.** Arranca otra vez con confirmación automática, ahora con una demora corta.

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json --Kafka:enable.auto.commit=true --Kafka:auto.commit.interval.ms=1000 --Aplicacion:DemoraMs=300
```

Espera los 10 segundos del grupo. Cuando deje de imprimir, presiona Ctrl+C. Anota el primer offset que
procesa en cada partición.

**Ventana 1**

```
bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
```

**Qué observar.** La salida tiene la forma del paso 2. Compara las dos listas con las del paso 2 y
anota en la bitácora qué cambió y por qué. En la Ventana 2 la línea `Confirmado automático` aparece
recién cuando el consumidor pide el siguiente evento, así que la confirmación que importa aquí no
siempre se ve en pantalla. El describe sí la muestra.

#### Paso 4. Saltar los pagos ya aplicados

Tiempo sugerido 12 min

**Para qué sirve.** Ajustas el procesamiento para que un pago que llega dos veces no se aplique dos
veces. Después repites la falla del paso 2 con confirmación manual.

**Predicción.** Anota qué crees que pasará con los pagos que el consumidor vuelve a recibir al
reiniciar, y cómo quedarán los saldos.

**Editor.** Abre `practicas/ACT-05-fallas-sin-perder-pagos/ConsumidorSaldos/Procesador.cs` y busca el
comentario `// Punto 1, inicio`. Entre ese comentario y `// Punto 1, fin` escribe el código que logre
esto

- Si el libro de saldos ya tiene aplicado el Id de este pago, el pago no se aplica otra vez.
- El consumidor imprime una línea que empiece con `[INFO]` avisando que lo salta.
- El método devuelve `true` para seguir con el siguiente evento.

Para saber qué puede responder el libro, abre `ConsumidorSaldos/LibroDeSaldos.cs` y mira sus métodos
públicos. Al terminar borra las líneas con la marca `COMPLETAR ACT-05` del punto 1, porque
`verificar.sh` la busca. Deja los comentarios de inicio y fin. Guarda el archivo.

**Ventana 1.** Compila. Si hay un error de compilación, corrige el código y repite.

```
bash bin/compilar.sh consumidor-saldos
```

Debe responder `[OK] consumidor-saldos compilado en apps/consumidor-saldos`. Después borra el libro y
reposiciona el grupo al inicio, igual que en el paso 3.

```
rm practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute
```

Deja escrita en la Ventana 1 la orden que mata el consumidor, como en el paso 2.

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

**Ventana 1.** Igual que en el paso 2, mata el consumidor entre dos confirmaciones. Espera la primera
línea `[INFO] Confirmado` en la Ventana 2 y, cuando después de ella aparezcan una o dos líneas `[OK]`
nuevas, ejecuta la orden.

En macOS o Linux

```
pkill -9 -f ConsumidorSaldos.dll
```

En Git Bash sobre Windows

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*ConsumidorSaldos.dll*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

Copia en la bitácora lo que alcanzó a mostrar y revisa el grupo.

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

**Ventana 2.** Arranca de nuevo.

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

Espera los 10 segundos del grupo. Cuando deje de imprimir, presiona Ctrl+C.

**Ventana 1**

```
bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
```

**Qué observar.** Al reiniciar, cada pago que ya estaba aplicado sale con una línea de esta forma

```
[INFO] partición=... offset=... id=... ya estaba aplicado, se salta
```

El texto exacto depende de lo que escribiste. Anota en la bitácora qué pagos se saltaron y compara la
salida de `saldos.sh` con la del paso 2.

#### Paso 5. Publicar pagos mezclados con eventos inválidos

Tiempo sugerido 5 min

**Para qué sirve.** El productor publica más pagos, y entre ellos algunos eventos con un formato
incorrecto. Ves qué hace el consumidor actual cuando llega uno.

**Predicción.** Abre `datos/act05-mezcla.txt` en tu editor y busca las líneas que no son un pago
completo. Anota qué crees que hará el consumidor cuando lea la primera.

**Ventana 1**

```
cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act05-mezcla.txt
```

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

Espera a que termine o deje de imprimir. Si sigue abierto, presiona Ctrl+C. Copia en la bitácora la
línea `[ERROR]` si aparece.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

**Qué observar.** Anota el LAG de cada partición. Anota también qué pasaría si arrancaras de nuevo el
mismo consumidor sin cambiar el código.

#### Paso 6. Apartar los inválidos en el topic de errores

Tiempo sugerido 8 min

**Para qué sirve.** Cambias el consumidor para que un evento inválido no lo detenga. Lo publica en
`pagos-act05-errores` con el motivo del rechazo y sigue con el siguiente.

**Predicción.** Anota cuántos eventos crees que llegarán al topic de errores y qué motivo tendrá cada
uno.

**Editor.** En `Procesador.cs` busca el comentario `// Punto 2, inicio`. Las líneas entre ese
comentario y `// Punto 2, fin` imprimen el error y detienen el consumidor. Reemplázalas por código que
logre esto

- Publica en el topic `_topicErrores` con el productor `_productorErrores` un mensaje con la misma
  clave y el mismo valor del evento original.
- El mensaje lleva un encabezado llamado `motivo` con el texto de la variable `motivo`.
- Espera a que la entrega termine antes de seguir.
- Imprime una línea `[INFO]` que diga que el evento se apartó.
- Devuelve `true` para seguir con el siguiente evento.

Al terminar borra la marca `COMPLETAR ACT-05` del punto 2, deja los comentarios de inicio y fin y
guarda el archivo.

**Ventana 1**

```
bash bin/compilar.sh consumidor-saldos
```

**Ventana 2**

```
dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
```

Espera a que deje de imprimir y presiona Ctrl+C. No lo mates con la orden de los pasos anteriores.
El consumidor confirma cada 5 eventos y puede quedar con algunos procesados sin confirmar. Al recibir
Ctrl+C los confirma antes de cerrar y por eso aparece una línea `[INFO] Confirmado` después de
`[INFO] Deteniendo el consumidor`. Si lo matas de golpe esos eventos quedan sin confirmar y el lag no
llega a cero.

**Ventana 1**

```
cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05-errores --partition 0 --offset earliest --max-messages 3 --timeout-ms 20000 --formatter-property print.headers=true --formatter-property print.key=true
```

**Qué observar.** Cada evento apartado sale en una línea con el encabezado, la clave y el valor
original, con esta forma

```
motivo:...	CTA-...	...
Processed a total of ... messages
```

Anota el motivo de cada uno y compáralo con las líneas que marcaste en `datos/act05-mezcla.txt`.

#### Paso 7. Revisar el grupo y los saldos finales

Tiempo sugerido 3 min

**Para qué sirve.** Compruebas que el grupo confirmó todo y que el libro tiene cada pago válido aplicado
una sola vez.

**Predicción.** Anota el lag que esperas en cada partición y qué listas de `saldos.sh` esperas vacías.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05
```

```
bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt datos/act05-mezcla.txt
```

```
head -5 practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
```

**Qué observar.** El describe empieza con `Consumer group 'saldos-act05' has no active members.`
`saldos.sh` compara ahora con los dos archivos de datos. El último comando muestra el inicio del libro,
con el saldo de cada cuenta. Anota todo en la bitácora.

### Tarea 3. Revisar el avance

Tiempo sugerido 2 min

En la Ventana 1 ejecuta

```
bash practicas/ACT-05-fallas-sin-perder-pagos/verificar.sh
```

El script solo revisa, no cambia nada. Cada punto cumplido sale con `[OK]` y la práctica está completa
cuando la última línea dice `[OK] ACT-05 completa`. Un punto pendiente sale con `[ERROR]` y una línea
`Pista` que dice qué paso falta. Si el consumidor sigue abierto en la Ventana 2, detenlo con Ctrl+C y
repite. Puedes ejecutarlo las veces que quieras.

### Tarea 4. Bitácora

Tiempo sugerido 3 min para completar la comparación y las preguntas

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Reparto de los pagos entre particiones | | |
| 2. Pagos que procesa al reiniciar y saldos | | |
| 3. Repetidos, perdidos o exactos con confirmación automática | | |
| 4. Pagos que vuelve a recibir y saldos | | |
| 5. Lo que hace el consumidor con el primer inválido | | |
| 6. Eventos en el topic de errores y sus motivos | | |
| 7. Lag final y listas de saldos.sh | | |

**Eventos procesados antes y después de la falla**

| Paso | Confirmación | Último offset impreso antes de matar | CURRENT-OFFSET al matar | Primer offset procesado al reiniciar | Pagos repetidos o sin aplicar |
|---|---|---|---|---|---|
| 2 | | | | | |
| 3 | | | | | |
| 4 | | | | | |

**Comparación entre ambos modos de confirmación.** Explica con tus propias palabras cuándo confirma
cada modo y qué riesgo trae cada uno, apoyándote en los pasos 2 y 3.

**Ajuste aplicado.** Describe lo que escribiste en el punto 1 y en el punto 2 de `Procesador.cs`.

**Salidas de la CLI.** Pega aquí los describe de los pasos 2, 3, 4, 5 y 7, la salida del topic de
errores del paso 6 y las salidas de `saldos.sh`.

**Preguntas**

1. ¿Por qué en el paso 2 se repitieron pagos y en el paso 3 pasó otra cosa? Apóyate en CURRENT-OFFSET.
2. ¿Por qué el punto 1 evita que un duplicado altere el saldo y por qué no resuelve lo que viste en el
   paso 3?
3. ¿Por qué el consumidor del paso 5 se detendría otra vez en el mismo evento si lo arrancaras sin
   cambiar el código?
4. ¿Por qué al final se detiene el consumidor con Ctrl+C y no matándolo de golpe?

### Si te atrasas

Si no alcanzas a terminar, deja la práctica en su estado final con

```
bash practicas/ACT-05-fallas-sin-perder-pagos/restaurar.sh
```

Primero ejecuta `preparar.sh`, que guarda tu `Procesador.cs` en `mi-procesador-anterior.txt` y borra
los topics, el grupo y los archivos `mi-*.json` de ACT-05. Después pone la versión completa de
`Procesador.cs`, compila, crea los dos topics, publica los dos archivos de datos y deja que el
consumidor procese todo hasta lag cero. Cuando la última línea diga
`[OK] ACT-05 restaurada en su estado final`, sigue con ACT-06 desde su sección Antes de empezar.
ACT-06 usa este mismo consumidor con los dos puntos completos.

### Resultado esperado
**Criterio de logro.** El registro identifica los eventos reprocesados, tras el ajuste reprocesar no altera el resultado, los eventos inválidos aparecen en el topic de errores y el grupo de consumidores termina con lag en cero.

Al ejecutar `bash practicas/ACT-05-fallas-sin-perder-pagos/verificar.sh`, la última línea dice `[OK] ACT-05 completa`.
