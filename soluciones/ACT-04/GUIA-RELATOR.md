# ACT-04 Guía del relator, Escalar el consumo y estimar el número de particiones

## Resumen

El alumno ve que un grupo reparte las particiones entre sus instancias y que cada cambio en el grupo obliga a repartir todo de nuevo. Compara una salida ordenada con Ctrl+C contra una caída, y entiende que la caída cuesta `session.timeout.ms` de espera y pagos leídos dos veces. Distingue `earliest` de `latest` con dos grupos nuevos. Termina con un cálculo de particiones que toma el mayor entre producción y consumo, sabe que el número de particiones limita a los consumidores activos y que la cifra se valida con pruebas de carga.

## Antes de la clase

- Comprueba que Kafka responde en `127.0.0.1:32100`. `preparar.sh` lo revisa primero y, si falla, pide ejecutar `bash bin/levantar.sh`.
- Ejecuta `preparar.sh` una vez en tu equipo. Compila el productor y el consumidor y deja `apps/` listo.
- Ten a mano `datos/act04-capacidades.txt` y el cálculo de throughput de ACT-02.
- Ensaya la orden que mata a c3 en el sistema de tus alumnos. En Windows conviene tener la orden de PowerShell copiada y lista.
- La práctica usa cinco ventanas de Git Bash. Muestra al inicio cómo ubicarlas para ver la 3, la 4 y la 5 a la vez.

Cuánto tarda `preparar.sh` no está medido. Depende sobre todo de la compilación. El RECORRIDO solo mide el recorrido completo, 181 s dirigido por script, y aclara que el tiempo de un alumno no está medido.

## Paso a paso

### Antes de empezar

**Predicción correcta.** El script compila, borra lo que haya de ACT-04 y termina con la línea `[OK] ACT-04 en su punto de partida`. En una máquina limpia no aparecen las líneas `Se borra`.

**Salida real.**

```
$ bash practicas/ACT-04-escalar-y-dimensionar/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Compilando las aplicaciones
[OK] productor compilado en apps/productor
[OK] consumidor compilado en apps/consumidor
[INFO] Se borra el grupo liquidacion-act04 y sus offsets
[INFO] Se borra el grupo liquidacion-act04-earliest y sus offsets
[INFO] Se borra el grupo liquidacion-act04-latest y sus offsets
[INFO] Se borra el topic pagos-act04 y sus eventos
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-earliest.txt
[INFO] Se borra practicas/ACT-04-escalar-y-dimensionar/mi-latest.txt
[OK] ACT-04 en su punto de partida. No existen el topic pagos-act04, los grupos de la práctica ni los archivos mi-*
```

Si un grupo de la práctica tiene consumidores conectados o el topic sigue creciendo, el script se detiene sin borrar nada y pide detenerlos con Ctrl+C.

**Qué preguntar al grupo.**
- ¿Por qué el script se niega a borrar si hay un consumidor conectado?
- ¿Qué cosas de ACT-04 borra y qué deja intacto?

### Paso 1. Crear el topic y copiar las plantillas

**Predicción correcta.** Pueden leer a la vez tantos consumidores como particiones, es decir tres. Un cuarto quedaría sin partición, como en ACT-02.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act04 --partitions 3 --replication-factor 1
Created topic pagos-act04.
$ cp practicas/ACT-04-escalar-y-dimensionar/plantillas/productor.json practicas/ACT-04-escalar-y-dimensionar/mi-productor.json
$ cp practicas/ACT-04-escalar-y-dimensionar/plantillas/consumidor.json practicas/ACT-04-escalar-y-dimensionar/mi-consumidor.json
```

Pide que abran `mi-consumidor.json` y ubiquen `group.id` en `liquidacion-act04`, `auto.offset.reset` en `earliest` y `session.timeout.ms` en `10000`. En `mi-productor.json`, `IntervaloMs` está en `200` y `partitioner` en `murmur2_random`.

**Qué preguntar al grupo.**
- ¿Qué limita el número de consumidores que trabajan a la vez en un grupo?
- ¿Para qué crees que sirve `session.timeout.ms` en 10 s y no en el valor por defecto?

### Paso 2. Arrancar el productor continuo

**Predicción correcta.** Cada cuenta va siempre a la misma partición, porque la clave decide la partición. Con tres cuentas y tres particiones, en esta corrida cada cuenta cayó en una partición distinta y las tres crecen al mismo ritmo, unos 5 pagos por segundo en total con `IntervaloMs` en 200.

**Salida real.**

```
[INFO] Publicando pagos sin parar en el topic pagos-act04 por 127.0.0.1:32100. Ctrl+C para detener.
[OK] Entregado cuenta=CTA-1001 partición=1 offset=0
[OK] Entregado cuenta=CTA-1002 partición=0 offset=0
[OK] Entregado cuenta=CTA-1010 partición=2 offset=0
[OK] Entregado cuenta=CTA-1001 partición=1 offset=1
[OK] Entregado cuenta=CTA-1002 partición=0 offset=1
[OK] Entregado cuenta=CTA-1010 partición=2 offset=1
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:11
pagos-act04:1:11
pagos-act04:2:10
(5 s después)
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:20
pagos-act04:1:20
pagos-act04:2:20
```

Entre las dos consultas cada partición creció 9 o 10. Los valores exactos dependen del momento en que se consulta. Lo que debe coincidir es que las tres crecen parejo y que cada cuenta mantiene su partición, CTA-1001 en la 1, CTA-1002 en la 0 y CTA-1010 en la 2.

**Qué preguntar al grupo.**
- ¿Qué pasaría con el reparto si dos de las tres cuentas cayeran en la misma partición?
- ¿Por qué el productor fija `murmur2_random` como particionador?

### Paso 3. Un consumidor en el grupo

**Predicción correcta.** c1 es el único del grupo y recibe las tres particiones. Como el grupo es nuevo y `auto.offset.reset` está en `earliest`, empieza desde el offset 0.

**Salida real.**

```
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [OK] partición=2 offset=0 clave=CTA-1010 monto=9245.64 COP
c1 [OK] partición=2 offset=1 clave=CTA-1010 monto=34835.45 COP
c1 [OK] partición=2 offset=2 clave=CTA-1010 monto=36689.53 COP
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04
GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          28              33              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          29              34              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          28              33              5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose
GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         3               -               pagos-act04:0,1,2    -               -                   
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --state
GROUP             COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE                #MEMBERS
liquidacion-act04 127.0.0.1:32101  (0)      range                Stable               1
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --list --type | grep -E 'GROUP|liquidacion-act04'
GROUP                                   TYPE                
liquidacion-act04                       Classic             
```

En el RECORRIDO c1 recibió su reparto 3,2 s después del comando. El CONSUMER-ID, los offsets y el LAG cambian en cada corrida. Lo que debe coincidir es una sola línea en `--members --verbose` con `pagos-act04:0,1,2`, la estrategia `range`, el estado `Stable` y el tipo `Classic`. Las columnas de época muestran `-` porque el grupo usa el protocolo clásico, el valor por defecto de librdkafka 2.16.

**Qué preguntar al grupo.**
- ¿Por qué el LAG no está en cero si c1 está leyendo?
- ¿Qué significa que el tipo sea Classic y que las columnas de época muestren un guion?

### Paso 4. Sumar un segundo consumidor

**Predicción correcta.** El grupo reparte de nuevo. Uno queda con dos particiones y el otro con una. c1 no conserva lo suyo mientras tanto, entrega las tres y recibe su parte nueva.

**Salida real.**

```
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
c2 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c2 [INFO] Recibe particiones 0, 1
GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          46              48              2               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          46              48              2               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          44              47              3               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka         2               -               pagos-act04:0,1      -               -                   
```

En el RECORRIDO c1 mostró su reparto nuevo 1,3 s después del comando. Quién se queda con dos particiones y cuáles cambia de una corrida a otra. Lo que debe coincidir es que c1 entrega las tres antes de recibir y que entre los dos cubren 0, 1 y 2 sin repetir.

**Qué preguntar al grupo.**
- ¿Por qué c1 entrega las tres particiones si al final se queda con una?
- ¿Quién lee la partición 2 mientras el grupo reparte?

### Paso 5. Sumar un tercer consumidor

**Predicción correcta.** Cada consumidor queda con una partición. Todos entregan lo que tienen y reciben de nuevo, incluso si al final les toca la misma partición.

**Salida real.**

```
c1 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c1 [INFO] Recibe particiones 0, 1, 2
c1 [INFO] Entrega particiones 0, 1, 2
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
c2 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c2 [INFO] Recibe particiones 0, 1
c2 [INFO] Entrega particiones 0, 1
c2 [INFO] Recibe particiones 0
c3 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c3 [INFO] Recibe particiones 1
GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     2          60              62              2               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          58              63              5               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     0          62              62              0               rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka
GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka         1               -               pagos-act04:1        -               -                   
liquidacion-act04 rdkafka-1cddc066-6d3f-4d3b-95df-48d1053fa240 /10.244.0.1     rdkafka         1               -               pagos-act04:0        -               -                   
```

En el RECORRIDO c1 recibió de nuevo 3,0 s después del comando. c1 entregó la partición 2 y volvió a recibir la misma. El reparto no sigue el orden de arranque y cambia de una corrida a otra. Lo que debe coincidir es una partición por consumidor y una línea `Entrega particiones` en cada ventana que ya tenía particiones.

**Qué preguntar al grupo.**
- ¿Qué ganarías con un cuarto consumidor en este topic?
- ¿Qué costo tiene que todos entreguen todo en cada cambio, aunque se queden con lo mismo?

### Paso 6. Detener c2 con Ctrl+C

**Predicción correcta.** c2 avisa al grupo que se va. El grupo reparte en el siguiente latido de los demás, que es cada 3 s por defecto. Uno de los dos que quedan toma una partición más.

**Salida real.**

```
c2 [INFO] Deteniendo el consumidor
c2 [INFO] Entrega particiones 0
c2 [OK] Consumidor cerrado
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 2
c3 [INFO] Entrega particiones 1
c3 [INFO] Recibe particiones 0, 1
GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          97              101             4               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          98              101             3               rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          100             100             0               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         1               -               pagos-act04:2        -               -                   
liquidacion-act04 rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka         2               -               pagos-act04:0,1      -               -                   
```

En el RECORRIDO c1 recibió su reparto nuevo 3,2 s después de Ctrl+C. En las corridas se vio entre 1 y 3,2 s. Quién se queda con dos particiones cambia de una corrida a otra. Lo que debe coincidir es que c2 imprime `Deteniendo el consumidor` y `Consumidor cerrado`, y que el reparto toma pocos segundos.

**Qué preguntar al grupo.**
- ¿Qué hizo c2 antes de cerrar que le permitió al grupo repartir tan rápido?
- ¿Por qué c3 entrega la partición que tenía si se queda con ella?

### Paso 7. Matar c3 de golpe

**Predicción correcta.** c3 no avisa. El grupo espera `session.timeout.ms`, 10 s en la plantilla, más el latido siguiente de c1. Mientras tanto la CLI sigue atribuyendo las particiones a c3 y su LAG crece. Después c1 recibe las tres y vuelve a leer desde el último offset confirmado, así que algunos pagos se leen dos veces.

**Salida real.**

```
$ pkill -9 -f Aplicacion:Nombre=c3
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          97              109             12              rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          98              109             11              rdkafka-dec5ec43-211b-4841-8448-88cc72a8189d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          108             109             1               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
c1 [INFO] Recibe particiones 2
c1 [INFO] Entrega particiones 2
c1 [INFO] Recibe particiones 0, 1, 2
c3 [OK] partición=1 offset=102 clave=CTA-1001 monto=31921.07 COP
c3 [OK] partición=0 offset=102 clave=CTA-1002 monto=10563.04 COP
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          124             130             6               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          124             130             6               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          124             129             5               rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 --members --verbose

GROUP             CONSUMER-ID                                  HOST            CLIENT-ID       #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT   TARGET-EPOCH    TARGET-ASSIGNMENT   
liquidacion-act04 rdkafka-df01ea7e-6f9e-49da-8f05-b0aada869701 /10.244.0.1     rdkafka         3               -               pagos-act04:0,1,2    -               -                   
(pagos que c3 ya había impreso y c1 volvió a imprimir: 11)
```

En el RECORRIDO, en la Mac, c1 recibió el reparto nuevo 12,0 s después del kill. En una corrida en Windows del 6 de diciembre de 2026, la orden de PowerShell de la guía del alumno mató solo a c3 y c1 recibió las tres particiones 9 s después. El tiempo exacto y la cantidad de pagos repetidos cambian de una corrida a otra. Lo que debe coincidir es una espera clara mayor que la del paso 6, el primer describe que todavía muestra el CONSUMER-ID de c3 y pagos repetidos. En esta corrida c3 había impreso hasta el offset 102 en las particiones 0 y 1, el grupo tenía confirmados 97 y 98, y c1 volvió a imprimir 11 pagos que c3 ya había impreso.

Usa el último punto como entrada a ACT-05.

**Qué preguntar al grupo.**
- ¿Qué propiedad de `mi-consumidor.json` explica la espera y cuánto sería si no estuviera fijada?
- ¿Por qué c1 lee pagos que c3 ya había procesado?
- ¿Qué tendría que hacer tu aplicación para que leer dos veces el mismo pago no haga daño?

### Paso 8. Comparar earliest y latest con grupos nuevos

**Predicción correcta.** Los dos grupos son nuevos y no tienen posición guardada. earliest empieza en el offset 0 de cada partición y lee toda la historia. latest empieza en el fin del topic y solo lee lo que llega después de recibir particiones.

**Salida real.**

```
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act04
pagos-act04:0:133
pagos-act04:1:133
pagos-act04:2:132
earliest [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04-earliest. Ctrl+C para detener.
earliest [INFO] Recibe particiones 0, 1, 2
earliest [OK] partición=2 offset=0 clave=CTA-1010 monto=9245.64 COP
earliest [OK] partición=2 offset=1 clave=CTA-1010 monto=34835.45 COP
earliest [OK] partición=2 offset=2 clave=CTA-1010 monto=36689.53 COP
earliest [INFO] Deteniendo el consumidor
earliest [INFO] Entrega particiones 0, 1, 2
earliest [OK] Consumidor cerrado
latest [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04-latest. Ctrl+C para detener.
latest [INFO] Recibe particiones 0, 1, 2
latest [OK] partición=1 offset=138 clave=CTA-1001 monto=11604.83 COP
latest [OK] partición=0 offset=138 clave=CTA-1002 monto=16148.62 COP
latest [OK] partición=2 offset=138 clave=CTA-1010 monto=25015.79 COP
latest [INFO] Deteniendo el consumidor
latest [INFO] Entrega particiones 0, 1, 2
latest [OK] Consumidor cerrado
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-earliest

Consumer group 'liquidacion-act04-earliest' has no active members.

GROUP                      TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04-earliest pagos-act04     0          157             158             1               -               -               -
liquidacion-act04-earliest pagos-act04     1          157             159             2               -               -               -
liquidacion-act04-earliest pagos-act04     2          156             158             2               -               -               -
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04-latest

Consumer group 'liquidacion-act04-latest' has no active members.

GROUP                    TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04-latest pagos-act04     0          157             160             3               -               -               -
liquidacion-act04-latest pagos-act04     1          157             160             3               -               -               -
liquidacion-act04-latest pagos-act04     2          156             159             3               -               -               -
```

El fin del topic era 133, 133 y 132. earliest empezó en 0 en las tres particiones y confirmó 157, 157 y 156, es decir 470 pagos. latest empezó en 138 en las tres y confirmó 157, 157 y 156, es decir 56 pagos. latest también se salta los pagos que llegan entre el comando y la asignación, en esta corrida 5 o 6 por partición. Los números cambian con el momento en que se arranca. Lo que debe coincidir es que earliest empieza en 0 en cada partición y latest empieza después del fin anotado.

**Qué preguntar al grupo.**
- ¿Qué pasaría si arrancas de nuevo el consumidor earliest con el mismo grupo?
- ¿Cuál de los dos valores usarías para un servicio nuevo de liquidación y por qué?
- ¿Por qué latest no empieza exactamente en el fin que anotaste?

### Paso 9. Medir el lag con un consumidor lento

**Predicción correcta.** Con 50 ms por pago, c4 procesa como mucho unos 20 pagos por segundo. Con `IntervaloMs` en 200 llegan unos 5 por segundo, c4 alcanza y el lag no crece. Con `IntervaloMs` en 20 llegan más de los que c4 procesa y el lag crece sin parar.

**Salida real.**

```
[OK] Entregado cuenta=CTA-1010 partición=2 offset=159
[INFO] Deteniendo el productor
[OK] 480 pagos entregados
$ for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
01:56:01
lag 14
01:56:06
lag 14
01:56:11
lag 13
01:56:16
lag 13
01:56:21
lag 14
(tramo de 25 s. El productor entregó 4.8 pagos por segundo y c4 procesó 4.8)
$ for i in 1 2 3 4 5; do date +%T; cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04 2>/dev/null | awk '$2=="pagos-act04" {s+=$6} END {print "lag " s+0}'; sleep 4; done
01:56:33
lag 215
01:56:38
lag 295
01:56:43
lag 374
01:56:48
lag 447
01:56:53
lag 525
(tramo de 25 s. El productor entregó 34.0 pagos por segundo y c4 procesó 18.7)
GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          416             586             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     1          416             586             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
liquidacion-act04 pagos-act04     2          415             585             170             rdkafka-fd1b4b5d-679a-4c8e-b3bd-d813c8140d4d /10.244.0.1     rdkafka
```

Las horas, los valores del lag y los ritmos cambian de una corrida a otra. Con `IntervaloMs` en 200 el lag se queda en un valor bajo y estable. En el RECORRIDO osciló entre 13 y 14 y depende del momento dentro de la confirmación automática, que es cada 5 s. Con `IntervaloMs` en 20 el lag pasó de 215 a 525 en 20 s, unos 15 pagos por segundo. Lo que debe coincidir es que la primera medición no crece y la segunda sí.

Con 34 pagos por segundo y unos 19 por consumidor harían falta dos consumidores como c4, y por lo tanto al menos dos particiones. Tres consumidores iguales procesarían cerca de 57 por segundo si el reparto es parejo. Es una cuenta y no una medición.

**Qué preguntar al grupo.**
- ¿Un consumidor lento siempre genera lag?
- ¿Cuántos consumidores como c4 harían falta para que el lag no crezca y cuántas particiones exige eso?
- ¿Qué pasaría si sumas un cuarto consumidor a un topic de tres particiones para bajar el lag?

### Paso 10. Ponerse al día

**Predicción correcta.** Al detener a c4 el lag queda congelado en lo que tenía pendiente y el grupo no tiene miembros. c5 no tiene demora, lee todo lo pendiente y deja el lag en cero.

**Salida real.**

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

Consumer group 'liquidacion-act04' has no active members.

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          418             586             168             -               -               -
liquidacion-act04 pagos-act04     1          418             587             169             -               -               -
liquidacion-act04 pagos-act04     2          416             585             169             -               -               -
c5 [INFO] Leyendo el topic pagos-act04 con el grupo liquidacion-act04. Ctrl+C para detener.
c5 [INFO] Recibe particiones 0, 1, 2
c5 [INFO] Deteniendo el consumidor
c5 [INFO] Entrega particiones 0, 1, 2
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group liquidacion-act04

Consumer group 'liquidacion-act04' has no active members.

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
liquidacion-act04 pagos-act04     0          586             586             0               -               -               -
liquidacion-act04 pagos-act04     1          587             587             0               -               -               -
liquidacion-act04 pagos-act04     2          585             585             0               -               -               -
```

Los offsets cambian de una corrida a otra. Lo que debe coincidir es que el primer describe muestra lag pendiente y `has no active members`, y el segundo muestra CURRENT-OFFSET igual a LOG-END-OFFSET y LAG 0 en las tres particiones.

**Qué preguntar al grupo.**
- ¿Desde dónde empezó a leer c5 y por qué no desde el offset 0?
- ¿Qué indica que el grupo quedó al día?

### Paso 11. Calcular el mínimo de particiones

Este paso no tiene salida en el RECORRIDO. Es un cálculo con `datos/act04-capacidades.txt`.

**Predicción correcta.** Manda el consumo.

- Throughput pico, 4500 pagos por segundo por 850 bytes son 3 825 000 bytes por segundo, es decir 3,825 MB/s.
- Por producción, 3,825 entre 1,5 MB/s por partición son 2,55. Redondeado hacia arriba, 3 particiones.
- Por consumo, 4500 entre 1000 pagos por segundo por partición son 4,5. Redondeado hacia arriba, 5 particiones.
- El mínimo inicial es el mayor, 5 particiones.

Con 1 048 576 bytes por MB el resultado es el mismo. El laboratorio tiene 3 particiones. Con 3, el consumo llega a 3000 pagos por segundo y en la hora pico el lag crecería 1500 por segundo. Con 5 particiones, el grupo puede tener como mucho 5 consumidores activos y un sexto queda sin partición.

**Qué preguntar al grupo.**
- ¿Por qué se toma el mayor de los dos y no el promedio?
- ¿Qué pasa si después de medir resulta que hacen falta más particiones y el topic ya tiene datos con clave?
- Si una cuenta concentra la mayoría de los pagos, ¿sirven de algo las particiones extra?

## Errores típicos

**Kafka no responde al preparar.**
- Síntoma. `preparar.sh` o `verificar.sh` sale con `[ERROR]` y pide ejecutar `bash bin/levantar.sh`.
- Causa. El clúster no está arriba.
- Solución. Ejecutar `bash bin/levantar.sh` desde la raíz y repetir.

**preparar.sh se niega a borrar.**
- Síntoma. El script dice que un grupo tiene consumidores conectados o que el topic sigue recibiendo pagos.
- Causa. Quedó abierto el productor o algún consumidor en otra ventana. Un consumidor que murió de golpe sigue en el grupo hasta 10 s.
- Solución. Detener todo con Ctrl+C, esperar unos 10 s si alguno se mató y repetir.

**Esperar el reparto tras matar a c3.**
- Síntoma. Después del kill, c1 no recibe nada durante varios segundos y el describe sigue mostrando a c3.
- Causa. Sin aviso de salida, el grupo espera `session.timeout.ms`, 10 s en la plantilla. Sin fijarlo serían 45 s.
- Solución. Esperar. No es una falla. Si el alumno borró la propiedad de `mi-consumidor.json`, la espera sube a unos 45 s.

**pkill no existe en Git Bash.**
- Síntoma. En Windows, `pkill -9 -f Aplicacion:Nombre=c3` responde que no encuentra el comando.
- Causa. Git Bash no trae pkill.
- Solución. Usar la orden de Windows de la guía del alumno.

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*Aplicacion:Nombre=c3*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

**Archivo de earliest o latest incompleto.**
- Síntoma. `mi-earliest.txt` o `mi-latest.txt` no termina en `Consumidor cerrado`, o `verificar.sh` dice que no tiene pagos.
- Causa. En Git Bash, Ctrl+C también corta a `tee` si se omitió `-i`.
- Solución. Copiar el comando completo con `tee -i`, tal como está en la guía.

**earliest no empieza en 0 o latest empieza en 0.**
- Síntoma. `verificar.sh` dice que `mi-earliest.txt` empieza en otro offset o que `mi-latest.txt` lee desde el offset 0.
- Causa. `auto.offset.reset` solo actúa si el grupo no tiene posición guardada. Si se repitió el paso 8 con el mismo grupo, retoma donde quedó. También pasa si se usó el valor contrario.
- Solución. Volver a empezar desde `preparar.sh`, que borra los dos grupos.

**Ruta con espacios.**
- Síntoma. Un script de Apache falla con un error de ruta.
- Causa. Los scripts de Apache fallan si la ruta tiene espacios.
- Solución. Usar siempre los envoltorios de `cli/`, como en todos los comandos de la guía.

**verificar.sh dice que el productor sigue o que hay consumidores conectados.**
- Síntoma. Sale `[ERROR] El topic pagos-act04 sigue recibiendo pagos` o un grupo con consumidores conectados.
- Causa. Quedó una ventana abierta en el paso 9 o 10.
- Solución. Ctrl+C en esa ventana y repetir `verificar.sh`.

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Consumidores que leen a la vez | | Tres, uno por partición |
| 2. Reparto de los pagos entre particiones | | Cada cuenta en una partición fija. En el RECORRIDO CTA-1002 en la 0, CTA-1001 en la 1 y CTA-1010 en la 2. Las tres crecen parejo |
| 3. Particiones de c1 | | 0, 1 y 2 |
| 4. Reparto entre c1 y c2 | | Una para uno y dos para el otro. En el RECORRIDO c1 con 2 y c2 con 0 y 1. Cambia entre corridas |
| 5. Reparto entre c1, c2 y c3 | | Una cada uno. En el RECORRIDO c1 con 2, c2 con 0 y c3 con 1 |
| 6. Quién toma la partición de c2 y cuánto tarda | | Uno de los que quedan. En el RECORRIDO c3, en 3,2 s. Entre 1 y 3,2 s en las corridas |
| 7. Cuánto tarda el grupo tras matar a c3 | | Unos 10 s de `session.timeout.ms` más el latido. 12,0 s en la Mac y 9 s en Windows |
| 7. Pagos leídos dos veces | | Sí. En el RECORRIDO 11. La cantidad cambia |
| 8. Primer offset con earliest | | 0 en cada partición |
| 8. Primer offset con latest | | Después del fin anotado. En el RECORRIDO 138 en las tres con fin 133, 133 y 132 |
| 9. Lag con IntervaloMs 200 | | Bajo y estable, 13 o 14 en el RECORRIDO |
| 9. Lag con IntervaloMs 20 | | Crece sin parar, de 215 a 525 en el RECORRIDO |
| 10. Lag al terminar c5 | | 0 en las tres particiones |
| 11. Qué manda, producción o consumo | | Consumo, 5 particiones contra 3 |

**Registro de asignaciones por escenario**

| Escenario | Consumidores activos | Particiones de cada consumidor | Segundos hasta el reparto nuevo |
|---|---|---|---|
| Paso 3, c1 solo | 1 | c1 con 0, 1 y 2 | 3,2 |
| Paso 4, se suma c2 | 2 | c1 con 2, c2 con 0 y 1 | 1,3 |
| Paso 5, se suma c3 | 3 | c1 con 2, c2 con 0, c3 con 1 | 3,0 |
| Paso 6, c2 sale con Ctrl+C | 2 | c1 con 2, c3 con 0 y 1 | 3,2 |
| Paso 7, c3 muere de golpe | 1 | c1 con 0, 1 y 2 | 12,0 en la Mac, 9 en Windows |

Los valores son los del RECORRIDO. Qué partición toca a cada uno y los segundos cambian de una corrida a otra. Lo que debe coincidir es la cantidad de consumidores activos, que entre todos cubren 0, 1 y 2 sin repetir, que los pasos 3 a 6 tardan pocos segundos y que el paso 7 tarda claramente más.

Estrategia `range`, estado `Stable` y tipo `Classic`.

**auto.offset.reset, paso 8**

| Grupo | Fin del topic antes de arrancar | Primer offset por partición | Pagos leídos |
|---|---|---|---|
| liquidacion-act04-earliest | 133, 133 y 132 | 0, 0 y 0 | 470 |
| liquidacion-act04-latest | 133, 133 y 132 | 138, 138 y 138 | 56 |

Los pagos leídos salen de los offsets confirmados en el describe de cada grupo. Cambian con el momento de arranque y de Ctrl+C. Lo que debe coincidir es que earliest parte en 0 y latest después del fin anotado.

**Medición del lag, paso 9**

| Medición | Lectura 1 | Lectura 2 | Lectura 3 | Lectura 4 | Lectura 5 | Pagos por segundo que crece el lag |
|---|---|---|---|---|---|---|
| IntervaloMs 200 | 14 | 14 | 13 | 13 | 14 | 0 |
| IntervaloMs 20 | 215 | 295 | 374 | 447 | 525 | Unos 15, de 215 a 525 en 20 s |

Las lecturas cambian en cada corrida. Lo que debe coincidir es que la primera fila queda plana y la segunda crece.

**Hoja de dimensionamiento, paso 11**

| Dato o cálculo | Valor |
|---|---|
| Throughput pico en pagos por segundo | 4500 |
| Throughput pico en MB/s | 3,825 |
| Capacidad de producción por partición | 1,5 MB/s |
| Capacidad de consumo por partición | 1000 pagos por segundo |
| Particiones por producción, redondeado hacia arriba | 2,55, es decir 3 |
| Particiones por consumo, redondeado hacia arriba | 4,5, es decir 5 |
| Mínimo inicial de particiones | 5 |
| Justificación del paralelismo requerido | Hacen falta 5 consumidores leyendo a la vez para procesar 4500 pagos por segundo, y un grupo no puede tener más consumidores activos que particiones. Con 3 el lag crecería 1500 por segundo en la hora pico. La cifra es un mínimo inicial que se valida con pruebas de carga |

**Salidas de la CLI.** El alumno pega sus describe de los pasos 3 a 10 y las mediciones del paso 9. Revisa que aparezcan los cambios de CONSUMER-ID entre pasos y la línea `has no active members` en el paso 10.

**Preguntas**

1. ¿Qué cambió en el reparto entre el paso 6 y el paso 7, y por qué tardó distinto?
   En el paso 6 c2 avisó que salía y el grupo repartió en el siguiente latido, en unos 3 s. En el paso 7 c3 murió sin avisar. El grupo esperó `session.timeout.ms`, 10 s en la plantilla, más el latido de c1. Mientras tanto nadie leyó las particiones de c3 y su LAG creció.
2. Explica `auto.offset.reset` con lo que leyeron earliest y latest. ¿Qué habría pasado si repetías el paso 8 con los mismos grupos?
   Solo actúa cuando el grupo no tiene posición guardada. earliest leyó desde el offset 0 de cada partición. latest empezó después del fin del topic y solo leyó lo nuevo. Con los mismos grupos los dos habrían retomado desde su último offset confirmado y la opción no habría tenido efecto.
3. ¿Cuántos consumidores de un grupo pueden trabajar a la vez con tu mínimo de particiones? ¿Qué le pasa a uno más?
   Cinco. Un sexto queda en el grupo sin partición y no lee nada, como el cuarto de ACT-02. Sirve solo de reserva si otro cae.
4. Con las mediciones del paso 9, ¿cómo ajustarías la estimación del paso 11? ¿Por qué hay que validarla con pruebas de carga?
   Se mide cuánto procesa de verdad un consumidor y si el lag crece con la carga esperada. Si un consumidor procesa menos que la capacidad asumida, se suben las particiones. Las capacidades del paso 11 son supuestos. El rendimiento real depende del código, del procesamiento de cada pago y del reparto de claves, y eso solo se ve midiendo.
5. ¿Por qué conviene acertar el número de particiones desde el inicio, si agregar particiones después cambia la partición de muchas claves?
   La partición sale de la clave y del número de particiones. Si se agregan particiones, muchas cuentas pasan a otra partición y sus pagos nuevos pueden leerse antes que los viejos que siguen pendientes en la partición anterior. Se pierde el orden por cuenta durante la transición.
6. Si una cuenta concentra gran parte de los pagos, ¿qué le pasa a la capacidad efectiva aunque tengas particiones de sobra?
   Todos los pagos de esa cuenta van a una sola partición y los lee un solo consumidor. Esa partición limita el ritmo aunque las demás estén ociosas. La capacidad efectiva queda por debajo de la suma de las particiones.

## Criterio de logro

**Entregable.** Registro de asignaciones por escenario, explicación de auto.offset.reset y hoja breve con throughput pico, capacidades asumidas por partición, cálculo del mínimo de particiones y justificación del paralelismo requerido.

**Criterio de logro.** El registro demuestra la reasignación entre instancias y distingue earliest y latest. El dimensionamiento toma el mayor valor entre el throughput pico dividido por la capacidad de producción por partición y el mismo throughput dividido por la capacidad de consumo por partición, redondeado hacia arriba, reconoce el límite de paralelismo del grupo y aclara que la estimación debe validarse con pruebas de carga.

`verificar.sh` comprueba la parte que deja rastro en Kafka y en los archivos. Revisa que existan `mi-productor.json` y `mi-consumidor.json`, que el topic tenga 3 particiones con pagos en todas, que el productor esté detenido, que el grupo `liquidacion-act04` no tenga miembros y tenga lag 0, que existan los grupos earliest y latest, que `mi-earliest.txt` empiece en 0 en cada partición y que `mi-latest.txt` no empiece en 0 en ninguna. No cambia nada y se puede repetir. Los totales de pagos y los offsets de latest cambian en cada corrida.

```
$ bash practicas/ACT-04-escalar-y-dimensionar/verificar.sh
[OK] mi-productor.json existe
[OK] mi-consumidor.json existe
[OK] El topic pagos-act04 tiene 3 particiones
[OK] El productor está detenido
[OK] El topic pagos-act04 tiene 1758 pagos en 3 particiones (p0=586 p1=587 p2=585)
[OK] El grupo liquidacion-act04 no tiene consumidores conectados
[OK] El grupo liquidacion-act04 confirmó los 1758 pagos (lag 0)
[OK] El grupo liquidacion-act04-earliest existe
[OK] Con earliest el primer offset de cada partición fue 0 (0:0 1:0 2:0)
[OK] El grupo liquidacion-act04-latest existe
[OK] Con latest el primer offset fue posterior al inicio (0:138 1:138 2:138)

[OK] ACT-04 completa
exit=0
```

El registro de asignaciones, la explicación de `auto.offset.reset` y la hoja de dimensionamiento no los revisa el script. Revísalos en la bitácora con la sección anterior.

## Si el grupo se atrasa

- Los pasos 2 a 6 son los que más ventanas piden. Si el grupo va lento, haz tú los pasos 4 y 5 en pantalla y que ellos anoten el reparto.
- El paso 7 conviene que lo haga cada uno, porque es la entrada a ACT-05. Si no hay tiempo, muéstralo tú y destaca la espera y los pagos repetidos.
- El paso 9 se puede mostrar en pantalla. Toma cerca de un minuto solo en las dos mediciones. Que el grupo calcule el crecimiento del lag con tus números.
- El paso 11 no requiere Kafka. Se puede dejar para el final o hacer entre todos en la pizarra.

Usa `restaurar.sh` cuando un alumno no alcanza a terminar o su estado quedó roto. Antes debe detener con Ctrl+C el productor y los consumidores abiertos, porque `preparar.sh` se niega a borrar si los hay.

```
bash practicas/ACT-04-escalar-y-dimensionar/restaurar.sh
```

El script ejecuta `preparar.sh`, que borra el topic `pagos-act04`, los tres grupos de la práctica y los archivos `mi-*` del alumno. Después copia las plantillas, crea el topic, arranca el productor hasta tener al menos 30 pagos, levanta los consumidores earliest y latest con sus grupos nuevos y guarda su salida en `mi-earliest.txt` y `mi-latest.txt`. Luego detiene el productor, deja que un consumidor del grupo `liquidacion-act04` lea todo hasta lag 0 y lo detiene. Termina con `[OK] ACT-04 restaurada en su estado final`. No reproduce los pasos 3 a 7 ni la medición del paso 9, así que el alumno pierde su registro de asignaciones si no lo anotó. Lo que el alumno hizo en ACT-04 se pierde. El RECORRIDO no trae una salida de `restaurar.sh` y su duración no está medida.
