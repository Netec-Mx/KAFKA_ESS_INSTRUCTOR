# Práctica 4. Escalar el consumo y estimar el número de particiones

## Objetivo de la práctica:
Al finalizar la práctica, serás capaz de:
- Predecir y comprobar cómo las claves determinan la partición y el orden, cómo los grupos reparten la carga y cómo estimar throughput y particiones según el volumen de mensajes y la capacidad de producción y de consumo por partición.
- Configurar un productor y un consumidor .NET en aplicaciones independientes, explicar el efecto de acks, idempotencia, group.id y auto.offset.reset, y escalar el consumo con varias instancias.

El participante levanta dos y luego tres instancias del consumidor .NET en el mismo grupo sobre un topic de tres particiones, mientras el productor .NET publica continuamente. Observa con la CLI las reasignaciones al sumar y detener instancias y compara auto.offset.reset con un grupo nuevo. A partir del throughput pico estimado en ACT-02 y de las capacidades de producción y de consumo por partición suministradas para el ejercicio, calcula un mínimo inicial de particiones (redondeando hacia arriba), contrasta el límite de consumidores activos con el número de particiones y explica cómo ajustar la estimación tras medir lag y rendimiento, considerando que agregar particiones después cambia la partición de muchas claves. Tiene en cuenta además que las claves con distribución desigual pueden limitar la capacidad efectiva.

- **Entregable.** Registro de asignaciones por escenario, explicación de auto.offset.reset y hoja breve con throughput pico, capacidades asumidas por partición, cálculo del mínimo de particiones y justificación del paralelismo requerido.

## Objetivo Visual 
![Diagrama de la práctica 4. Un productor .NET publica sin parar en pagos-act04 y los consumidores .NET del grupo liquidacion-act04 se reparten las particiones, junto a los grupos earliest y latest](images/practica04.png)

## Duración aproximada:
- 44 minutos.

## Tabla de ayuda:

| Dato | Valor |
| --- | --- |
| Código de la práctica | ACT-04 |
| Carpeta de la práctica | `practicas/ACT-04-escalar-y-dimensionar` |
| Terminal | Git Bash, en la carpeta raíz del repositorio |
| Ventanas de Git Bash | 5 |
| Kafka | `127.0.0.1:32100`, sin TLS ni autenticación |
| Topics | `pagos-act04` |
| Grupos de consumidores | `liquidacion-act04`, `liquidacion-act04-earliest`, `liquidacion-act04-latest` |
| Versiones | Apache Kafka 4.2.1, Strimzi 1.2.0, .NET 10, Confluent.Kafka 2.16 |
| Usuarios y contraseñas | No se usan |

## Instrucciones 
- Todos los comandos se escriben en Git Bash, desde la carpeta raíz del repositorio del curso.
- Antes de cada paso, anota tu predicción en la bitácora del final. Después ejecuta y compara.
- Copia cada comando completo, en una sola línea, tal como está.
- En esta práctica usas cinco ventanas de Git Bash, todas en la carpeta raíz del repositorio. Cada
  aplicación corre en su propia ventana y se queda corriendo hasta que la detienes.
  - La **Ventana 1** es para el topic, las consultas con la CLI y las mediciones.
  - La **Ventana 2** es para el productor. Al final la usas para dos productores más.
  - La **Ventana 3** es para el consumidor c1. Al final la usas para c4 y c5.
  - La **Ventana 4** es para el consumidor c2. Después la usas para el consumidor earliest.
  - La **Ventana 5** es para el consumidor c3. Después la usas para el consumidor latest.
- Ubica las ventanas de modo que veas la 3, la 4 y la 5 a la vez. Así notas cuándo cada consumidor
  entrega y recibe particiones.

### Tarea 1. Antes de empezar

Tiempo sugerido 3 min

Deja la práctica en su punto de partida. En la Ventana 1 ejecuta

```
bash practicas/ACT-04-escalar-y-dimensionar/preparar.sh
```

El script compila el productor y el consumidor, así que tarda un poco. Para seguir, la última línea
debe empezar con `[OK] ACT-04 en su punto de partida`. Si ves una línea con `[ERROR]`, lee la pista
que la acompaña, corrige lo que indica y vuelve a ejecutarlo.

### Tarea 2. Pasos

#### Paso 1. Crear el topic y copiar las plantillas

Tiempo sugerido 2 min

**Para qué sirve.** Creas el topic de tres particiones y copias las dos plantillas de configuración
a tus propios archivos `mi-productor.json` y `mi-consumidor.json`. En esta práctica no necesitas
cambiarlos. Ábrelos en tu editor y ubica `group.id`, `auto.offset.reset` y `session.timeout.ms`
en el del consumidor, y `IntervaloMs` en el del productor. Los vas a necesitar más adelante.

**Predicción.** Anota cuántos consumidores de un mismo grupo crees que pueden leer a la vez de un
topic de tres particiones.

**Ventana 1**

```
cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act04 --partitions 3 --replication-factor 1
```

```
cp practicas/ACT-04-escalar-y-dimensionar/plantillas/productor.json practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
```

```
cp practicas/ACT-04-escalar-y-dimensionar/plantillas/consumidor.json practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json
```

**Qué observar.** El primer comando responde `Created topic pagos-act04.` Las copias no imprimen nada.

#### Paso 2. Arrancar el productor continuo

Tiempo sugerido 3 min

**Para qué sirve.** El productor .NET publica pagos sin parar con tres cuentas como clave. Queda
corriendo durante casi toda la práctica, así los consumidores siempre tienen trabajo.

**Predicción.** Anota cómo crees que se repartirán los pagos entre las tres particiones.

**Ventana 2**

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
```

No lo cierres. Imprime una línea por cada pago entregado, con esta forma

```
[INFO] Publicando pagos sin parar en el topic pagos-act04 por 127.0.0.1:32100. Ctrl+C para detener.
[OK] Entregado cuenta=CTA-... partición=... offset=...
```

**Ventana 1.** Ejecuta esta consulta, espera unos cinco segundos y ejecútala otra vez

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
```

**Qué observar.** Cada consulta muestra una línea por partición, con la forma `pagos-act04:...:...`.
Anota los valores de las dos consultas y compara cuánto creció cada partición.

#### Paso 3. Un consumidor en el grupo

Tiempo sugerido 3 min

**Para qué sirve.** Levantas la primera instancia del consumidor, c1, en el grupo
`liquidacion-act04`. Después revisas el grupo con la CLI desde cuatro ángulos.

**Predicción.** Anota qué particiones crees que recibirá c1.

**Ventana 3**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c1
```

No lo cierres. Espera a que aparezca la línea `Recibe particiones`. La salida tiene esta forma

```
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones ...
c1 [OK] partición=... offset=... clave=CTA-... monto=... COP
```

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --state
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --list --type | grep -E 'GROUP|liquidacion-act04'
```

**Qué observar.** El primer describe muestra una línea por partición y qué consumidor la lee, en la
columna CONSUMER-ID. El de `--members --verbose` muestra una línea por consumidor, con esta forma

```
GROUP             CONSUMER-ID       HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT
liquidacion-act04 rdkafka-...       ...             rdkafka         ...             ...             pagos-act04:...      ...             ...
```

El de `--state` muestra el coordinador, la estrategia de reparto, el estado y la cantidad de
miembros. El último muestra el tipo de grupo. Anota en la bitácora qué particiones tiene c1, la
estrategia, el estado y el tipo.

#### Paso 4. Sumar un segundo consumidor

Tiempo sugerido 3 min

**Para qué sirve.** Levantas c2 en el mismo grupo mientras c1 sigue leyendo. El grupo tiene que
repartir de nuevo las tres particiones.

**Predicción.** Anota cómo crees que quedarán repartidas las particiones entre c1 y c2, y qué crees
que hace c1 con las que ya tenía.

**Ventana 4**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c2
```

No lo cierres. Mira la Ventana 3 y la 4 hasta que las dos muestren una línea `Recibe particiones`
nueva. Las líneas de c1 que cambian tienen esta forma

```
c1 [INFO] Entrega particiones ...
c1 [INFO] Recibe particiones ...
```

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
```

**Qué observar.** Anota en la bitácora las particiones de cada consumidor y cuánto tardó c1 en
mostrar su reparto nuevo. Compara el CONSUMER-ID de cada partición con el del paso 3.

#### Paso 5. Sumar un tercer consumidor

Tiempo sugerido 3 min

**Para qué sirve.** Levantas c3. Ahora hay tantos consumidores como particiones.

**Predicción.** Anota qué partición crees que recibirá cada uno y si crees que c1 y c2 conservarán
alguna de las que tenían.

**Ventana 5**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c3
```

No lo cierres. Espera a que las ventanas 3, 4 y 5 muestren una línea `Recibe particiones` nueva.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
```

**Qué observar.** Anota las particiones de cada consumidor. Revisa en cada ventana las líneas
`Entrega particiones` y `Recibe particiones` de este cambio y anota qué entregó y qué recibió cada uno.

#### Paso 6. Detener c2 con Ctrl+C

Tiempo sugerido 3 min

**Para qué sirve.** Detienes una instancia de forma ordenada, como cuando se apaga un servicio para
desplegarlo. El consumidor avisa al grupo que se va.

**Predicción.** Anota quién crees que se quedará con la partición de c2 y cuánto crees que tardará
el reparto.

**Ventana 4.** Presiona Ctrl+C para detener c2. En Git Bash sobre Windows es la misma tecla. Al
cerrar, c2 imprime líneas con esta forma

```
c2 [INFO] Deteniendo el consumidor
c2 [INFO] Entrega particiones ...
c2 [OK] Consumidor cerrado
```

Espera a que la Ventana 3 y la 5 muestren una línea `Recibe particiones` nueva.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
```

**Qué observar.** Anota las particiones de c1 y c3 y cuánto tardó el reparto desde que presionaste
Ctrl+C.

#### Paso 7. Matar c3 de golpe

Tiempo sugerido 4 min

**Para qué sirve.** Simulas una caída. El proceso de c3 muere sin avisar al grupo, como si se
apagara la máquina. Comparas lo que pasa con el paso 6.

**Predicción.** Anota cuánto crees que tardará el grupo en darse cuenta, qué crees que mostrará la
CLI mientras tanto y si crees que algún pago se leerá dos veces.

**Ventana 1.** La orden depende de tu sistema. Ejecuta solo la que corresponde.

En macOS o Linux

```
pkill -9 -f Aplicacion:Nombre=c3
```

En Windows con Git Bash, que no trae `pkill`, esta orden hace lo mismo y mata solo a c3

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*Aplicacion:Nombre=c3*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

Apenas termine, ejecuta en la Ventana 1

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

Ahora mira la Ventana 3 y mide cuántos segundos pasan hasta que c1 muestra una línea
`Recibe particiones` nueva. Cuando aparezca, ejecuta en la Ventana 1

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
```

**Qué observar.** En la Ventana 5, c3 no imprime `Deteniendo el consumidor` ni `Consumidor cerrado`.
Compara su último offset en cada partición con los primeros offsets que imprime c1 en esas
particiones después del reparto. Anota el tiempo de espera y compáralo con el del paso 6. Busca en
`mi-consumidor.json` la propiedad que explica esa espera. En el primer describe mira a quién se
atribuyen las particiones de c3 y su LAG.

#### Paso 8. Comparar earliest y latest con grupos nuevos

Tiempo sugerido 5 min

**Para qué sirve.** `auto.offset.reset` dice desde dónde lee un grupo que todavía no tiene posición
guardada. Levantas dos consumidores, cada uno con un grupo nuevo, uno con `earliest` y otro con
`latest`. La salida de cada uno se guarda en un archivo con `tee -i`, porque `verificar.sh` revisa
esos archivos. La opción `-i` hace que `tee` ignore Ctrl+C. Así, al detener el consumidor, `tee`
sigue escribiendo hasta la última línea y el archivo queda completo. Sin `-i`, Ctrl+C también
cortaría `tee` y el archivo quedaría a medias.

**Predicción.** Anota desde qué offset crees que empezará a leer cada uno en cada partición, y
cuántos pagos crees que leerá cada uno.

**Ventana 1.** Anota el fin del topic justo antes de arrancar los dos consumidores

```
cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
```

**Ventana 4**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Kafka:group.id=liquidacion-act04-earliest --Kafka:auto.offset.reset=earliest --Aplicacion:Nombre=earliest | tee -i practicas/ACT-04-escalar-y-dimensionar/mi-earliest.txt
```

**Ventana 5**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Kafka:group.id=liquidacion-act04-latest --Kafka:auto.offset.reset=latest --Aplicacion:Nombre=latest | tee -i practicas/ACT-04-escalar-y-dimensionar/mi-latest.txt
```

Déjalos leer unos 15 segundos con el productor todavía corriendo. Después presiona Ctrl+C en la
Ventana 4 y luego en la Ventana 5. Cada uno termina con la línea `[OK] Consumidor cerrado`.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-earliest
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-latest
```

**Qué observar.** Abre `mi-earliest.txt` y `mi-latest.txt` en tu editor. Anota el primer offset que
leyó cada uno en cada partición y compáralo con el fin del topic que anotaste antes de arrancarlos.
Cada describe empieza con `Consumer group '...' has no active members.` y sigue con la tabla de
siempre.

#### Paso 9. Medir el lag con un consumidor lento

Tiempo sugerido 5 min

**Para qué sirve.** Mides cuándo un consumidor alcanza a lo que llega y cuándo se queda atrás. Usas
un solo consumidor, c4, al que `--Aplicacion:DemoraMs=50` le agrega una espera de 50 ms por cada
pago. Primero lo enfrentas al productor con su ritmo de la plantilla, `IntervaloMs` en 200, y después
a un productor con `IntervaloMs` en 20. Es la base para ajustar una estimación
de particiones con mediciones.

**Predicción.** Calcula cuántos pagos por segundo puede procesar c4 con 50 ms por pago. Anota si
crees que el lag crecerá en cada una de las dos mediciones.

**Ventana 3.** Presiona Ctrl+C para detener c1.

**Ventana 2.** Presiona Ctrl+C para detener el productor. Al cerrar imprime una línea con la forma
`[OK] ... pagos entregados`.

**Ventana 3**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c4 --Aplicacion:DemoraMs=50
```

**Ventana 2.** Primera medición, con el ritmo de la plantilla

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
```

**Ventana 1.** Este comando consulta el lag total del grupo cinco veces, cada cuatro segundos. Tarda
unos 25 segundos. Espera a que termine

```
for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
```

Cada consulta imprime dos líneas, con esta forma

```
..:..:..
lag ...
```

**Ventana 2.** Presiona Ctrl+C para detener este productor. Segunda medición, con el productor más
rápido

```
dotnet apps/productor/Pagos.Productor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-productor.json --Aplicacion:IntervaloMs=20
```

**Ventana 1.** Repite la medición y espera a que termine

```
for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
```

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

**Qué observar.** Anota las cinco lecturas de cada medición. Con la primera y la última lectura de
la segunda medición, calcula cuántos pagos por segundo crece el lag. Piensa cuántos consumidores
como c4 harían falta para que el lag no crezca y cuántas particiones exigiría eso.

#### Paso 10. Ponerse al día

Tiempo sugerido 2 min

**Para qué sirve.** Detienes la carga y dejas que un consumidor sin demora lea todo lo pendiente,
para cerrar el grupo con lag en cero.

**Predicción.** Anota qué lag crees que tendrá el grupo después de detener a c4 y qué lag tendrá
cuando c5 termine de leer.

**Ventana 2.** Presiona Ctrl+C para detener el productor.

**Ventana 3.** Presiona Ctrl+C para detener c4.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

**Ventana 3**

```
dotnet apps/consumidor/Pagos.Consumidor.dll --configuracion practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json --Aplicacion:Nombre=c5
```

Espera a que deje de imprimir pagos y presiona Ctrl+C.

**Ventana 1**

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
```

**Qué observar.** Anota el LAG de cada partición en los dos describe.

#### Paso 11. Calcular el mínimo de particiones

Tiempo sugerido 4 min

**Para qué sirve.** Estimas cuántas particiones necesitaría el topic de pagos en producción. Partes
del throughput pico que calculaste en ACT-02 y de las capacidades por partición del ejercicio.

**Predicción.** Antes de calcular, anota si crees que manda la producción o el consumo.

Abre `datos/act04-capacidades.txt` en tu editor. Trae los pagos por segundo en hora pico, el tamaño
medio de un pago, la capacidad de producción por partición en MB/s y la capacidad de consumo por
partición en pagos por segundo. Toma 1 MB como 1 000 000 de bytes.

1. Calcula el throughput pico en pagos por segundo y en MB/s, como en ACT-02.
2. Divide el throughput pico en MB/s por la capacidad de producción por partición.
3. Divide el throughput pico en pagos por segundo por la capacidad de consumo por partición.
4. Redondea cada resultado hacia arriba. El mínimo inicial es el mayor de los dos.

**Qué observar.** Compara tu mínimo con las tres particiones del laboratorio y con lo que viste en
los pasos 5 y 9. Completa la hoja de dimensionamiento de la bitácora.

### Tarea 3. Revisar el avance

Tiempo sugerido 2 min

En la Ventana 1 ejecuta

```
bash practicas/ACT-04-escalar-y-dimensionar/verificar.sh
```

El script solo revisa, no cambia nada, y tarda unos segundos. Cada punto cumplido sale con `[OK]` y
la práctica está completa cuando la última línea dice `[OK] ACT-04 completa`. Un punto pendiente
sale con `[ERROR]` y una línea `Pista` que dice qué falta. Puedes ejecutarlo las veces que quieras.

### Tarea 4. Bitácora

Tiempo sugerido 2 min para completar la hoja de dimensionamiento y las preguntas

Copia esta plantilla en tu archivo de bitácora y complétala durante la práctica.

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Consumidores que leen a la vez | | |
| 2. Reparto de los pagos entre particiones | | |
| 3. Particiones de c1 | | |
| 4. Reparto entre c1 y c2 | | |
| 5. Reparto entre c1, c2 y c3 | | |
| 6. Quién toma la partición de c2 y cuánto tarda | | |
| 7. Cuánto tarda el grupo tras matar a c3 | | |
| 7. Pagos leídos dos veces | | |
| 8. Primer offset con earliest | | |
| 8. Primer offset con latest | | |
| 9. Lag con IntervaloMs 200 | | |
| 9. Lag con IntervaloMs 20 | | |
| 10. Lag al terminar c5 | | |
| 11. Qué manda, producción o consumo | | |

**Registro de asignaciones por escenario**

| Escenario | Consumidores activos | Particiones de cada consumidor | Segundos hasta el reparto nuevo |
|---|---|---|---|
| Paso 3, c1 solo | | | |
| Paso 4, se suma c2 | | | |
| Paso 5, se suma c3 | | | |
| Paso 6, c2 sale con Ctrl+C | | | |
| Paso 7, c3 muere de golpe | | | |

Anota también la estrategia, el estado y el tipo de grupo del paso 3.

**auto.offset.reset, paso 8**

| Grupo | Fin del topic antes de arrancar | Primer offset por partición | Pagos leídos |
|---|---|---|---|
| liquidacion-act04-earliest | | | |
| liquidacion-act04-latest | | | |

**Medición del lag, paso 9**

| Medición | Lectura 1 | Lectura 2 | Lectura 3 | Lectura 4 | Lectura 5 | Pagos por segundo que crece el lag |
|---|---|---|---|---|---|---|
| IntervaloMs 200 | | | | | | |
| IntervaloMs 20 | | | | | | |

**Hoja de dimensionamiento, paso 11**

| Dato o cálculo | Valor |
|---|---|
| Throughput pico en pagos por segundo | |
| Throughput pico en MB/s | |
| Capacidad de producción por partición | |
| Capacidad de consumo por partición | |
| Particiones por producción, redondeado hacia arriba | |
| Particiones por consumo, redondeado hacia arriba | |
| Mínimo inicial de particiones | |
| Justificación del paralelismo requerido | |

**Salidas de la CLI.** Pega aquí las salidas de los describe de los pasos 3 a 10 y las mediciones del
paso 9.

**Preguntas**

1. ¿Qué cambió en el reparto entre el paso 6 y el paso 7, y por qué tardó distinto?
2. Explica `auto.offset.reset` con lo que leyeron earliest y latest. ¿Qué habría pasado si repetías
   el paso 8 con los mismos grupos?
3. ¿Cuántos consumidores de un grupo pueden trabajar a la vez con tu mínimo de particiones? ¿Qué le
   pasa a uno más?
4. Con las mediciones del paso 9, ¿cómo ajustarías la estimación del paso 11? ¿Por qué hay que
   validarla con pruebas de carga?
5. ¿Por qué conviene acertar el número de particiones desde el inicio, si agregar particiones
   después cambia la partición de muchas claves?
6. Si una cuenta concentra gran parte de los pagos, ¿qué le pasa a la capacidad efectiva aunque
   tengas particiones de sobra?

### Si te atrasas

Si no alcanzas a terminar, primero detén con Ctrl+C el productor y los consumidores que sigan
abiertos. Después deja la práctica en su estado final con

```
bash practicas/ACT-04-escalar-y-dimensionar/restaurar.sh
```

El script ejecuta `preparar.sh`, que borra lo que hiciste en ACT-04, y después lo hace de nuevo sin tu
intervención. Copia las plantillas, crea el topic, arranca el productor, levanta los consumidores
earliest y latest y deja el grupo `liquidacion-act04` con lag en cero. Va imprimiendo líneas
`[INFO]` con cada etapa. Cuando la última línea diga `[OK] ACT-04 restaurada en su estado final`,
sigue con ACT-05 desde su sección Antes de empezar.

### Resultado esperado
**Criterio de logro.** El registro demuestra la reasignación entre instancias y distingue earliest y latest. El dimensionamiento toma el mayor valor entre el throughput pico dividido por la capacidad de producción por partición y el mismo throughput dividido por la capacidad de consumo por partición, redondeado hacia arriba, reconoce el límite de paralelismo del grupo y aclara que la estimación debe validarse con pruebas de carga.

Al ejecutar `bash practicas/ACT-04-escalar-y-dimensionar/verificar.sh`, la última línea dice `[OK] ACT-04 completa`.
