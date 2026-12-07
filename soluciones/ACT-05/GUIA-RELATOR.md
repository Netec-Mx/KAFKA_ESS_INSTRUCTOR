# ACT-05 Guía del relator, Provocar fallas en el consumidor sin perder pagos

## Resumen

El alumno ve que la confirmación manual después de procesar repite pagos cuando el consumidor muere entre dos confirmaciones, y que la confirmación automática de .NET puede dar por leído un pago que todavía no se procesó y perderlo. Aprende que el remedio para los duplicados está en la aplicación, que salta un Id ya aplicado, y que ese remedio no cubre la pérdida. Al final aparta los eventos inválidos en un topic de errores para que el consumidor siga, y deja el grupo con lag en cero.

## Antes de la clase

- Comprueba que Kafka responde. `preparar.sh` lo revisa primero y, si falla, pide ejecutar `bash bin/levantar.sh`.
- Ejecuta `preparar.sh` en tu equipo y confirma la última línea `[OK] ACT-05 en su punto de partida`.
- En Windows ten a mano la orden de PowerShell que mata el consumidor, porque Git Bash no trae `pkill`.
- El tiempo de `preparar.sh` no está medido. El RECORRIDO completo, de R1 a R7, tomó 118 s dirigido por script, con unas tres esperas de 8 a 9 s tras cada muerte del consumidor. El tiempo de un alumno, que además escribe el código, no está medido.

## Paso a paso

En el RECORRIDO los pasos se llaman R1 a R7. R1 es el paso 1, R2 el paso 2 y así hasta R7. Las pistas de `verificar.sh` también nombran R2, R4 o R6. Explícale al grupo esa equivalencia.

### Antes de empezar

**Predicción correcta.** El script compila el consumidor, borra lo que hubiera de ACT-05 y deja `Procesador.cs` con los dos puntos por completar. La última línea empieza con `[OK] ACT-05 en su punto de partida`.

**Salida real.**

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/preparar.sh
[OK] Kafka responde en 127.0.0.1:32100
[INFO] Compilando la aplicación
[OK] consumidor-saldos compilado en apps/consumidor-saldos
[INFO] Se borra el grupo saldos-act05 y sus offsets
[INFO] Se borra el topic pagos-act05 y sus eventos
[INFO] Se borra el topic pagos-act05-errores y sus eventos
[INFO] Se borra practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
[OK] ACT-05 en su punto de partida. No existen los topics pagos-act05 y pagos-act05-errores, el grupo saldos-act05 ni los archivos mi-*.json
```

Las líneas `Se borra` solo aparecen si había algo que borrar. En un equipo limpio no salen.

**Qué preguntar al grupo.**
- ¿Por qué el script no se debe ejecutar a mitad de la práctica?
- ¿Dónde queda guardado tu `Procesador.cs` si lo ejecutas de nuevo?

### Paso 1. Crear los topics y publicar los pagos

**Predicción correcta.** Hay 40 pagos de tres cuentas. La clave es la cuenta y la CLI usa el particionador de Java, así que cada cuenta cae siempre en la misma partición. CTA-1002 tiene 14 pagos y queda en la partición 0. CTA-1001 tiene 13 y queda en la 1. CTA-1010 tiene 13 y queda en la 2. En `mi-consumidor.json` el alumno ve `enable.auto.commit` en `false` y `ConfirmarCada` en `5`.

**Salida real.**

```
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05 --partitions 3 --replication-factor 1
Created topic pagos-act05.
$ cli/kafka-topics.sh --bootstrap-server 127.0.0.1:32100 --create --topic pagos-act05-errores --partitions 1 --replication-factor 1
Created topic pagos-act05-errores.
$ cli/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05
pagos-act05:0:14
pagos-act05:1:13
pagos-act05:2:13
```

Este reparto no cambia entre corridas porque depende solo de la clave.

**Qué preguntar al grupo.**
- ¿Por qué cada partición tiene pagos de una sola cuenta?
- ¿Qué pasaría con el orden de los pagos de una cuenta si se publicaran sin clave?
- Con `ConfirmarCada` en 5, ¿cuántos pagos puede tener procesados sin confirmar el consumidor en el peor caso?

### Paso 2. Matar el consumidor en medio de un lote

**Predicción correcta.** El consumidor confirma después de procesar, cada 5 pagos. Si muere después de una confirmación y antes de la siguiente, los pagos que procesó en ese intervalo ya están en el libro pero no están confirmados. Al reiniciar, el grupo retoma desde el último offset confirmado y esos pagos se aplican otra vez. La cuenta de esa partición queda con saldo de más y ningún pago queda sin aplicar.

**Salida real.** Terminal del primer arranque, el describe tras matarlo, el reinicio y `saldos.sh`.

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 0. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=0 id=a0500000-0000-4000-8000-000000000003 cuenta=CTA-1010 monto=38000.00 saldo=38000.00
[OK] partición=2 offset=1 id=a0500000-0000-4000-8000-000000000006 cuenta=CTA-1010 monto=48000.00 saldo=86000.00
[OK] partición=2 offset=2 id=a0500000-0000-4000-8000-000000000009 cuenta=CTA-1010 monto=80000.00 saldo=166000.00
[OK] partición=2 offset=3 id=a0500000-0000-4000-8000-000000000010 cuenta=CTA-1010 monto=97000.00 saldo=263000.00
[OK] partición=2 offset=4 id=a0500000-0000-4000-8000-000000000015 cuenta=CTA-1010 monto=112000.00 saldo=375000.00
[INFO] Confirmado partición=2 offset=5
[OK] partición=2 offset=5 id=a0500000-0000-4000-8000-000000000017 cuenta=CTA-1010 monto=49000.00 saldo=424000.00
[OK] partición=2 offset=6 id=a0500000-0000-4000-8000-000000000020 cuenta=CTA-1010 monto=64000.00 saldo=488000.00
[OK] partición=2 offset=7 id=a0500000-0000-4000-8000-000000000022 cuenta=CTA-1010 monto=29000.00 saldo=517000.00
```

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          -               14              -               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          -               13              -               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          5               13              8               rdkafka-44c5fe8a-6d2d-4fbb-b3e0-b3c55a5e6b25 /10.244.0.1     rdkafka
```

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 8. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=2 offset=5 id=a0500000-0000-4000-8000-000000000017 cuenta=CTA-1010 monto=49000.00 saldo=566000.00
[OK] partición=2 offset=6 id=a0500000-0000-4000-8000-000000000020 cuenta=CTA-1010 monto=64000.00 saldo=630000.00
[OK] partición=2 offset=7 id=a0500000-0000-4000-8000-000000000022 cuenta=CTA-1010 monto=29000.00 saldo=659000.00
[OK] partición=2 offset=8 id=a0500000-0000-4000-8000-000000000027 cuenta=CTA-1010 monto=88000.00 saldo=747000.00
...
[INFO] Deteniendo el consumidor
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
```

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00     1092000.00           0.00
CTA-1010        991000.00     1133000.00      142000.00
Pagos aplicados más de una vez, 3
  a0500000-0000-4000-8000-000000000017 CTA-1010 49000.00
  a0500000-0000-4000-8000-000000000020 CTA-1010 64000.00
  a0500000-0000-4000-8000-000000000022 CTA-1010 29000.00
Pagos sin aplicar, 0
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          14              14              0               -               -               -
saldos-act05    pagos-act05     1          13              13              0               -               -               -
saldos-act05    pagos-act05     2          13              13              0               -               -               -
```

En el RECORRIDO el primer pago del reinicio salió a los 9 s. Es el consumidor muerto que sigue en el grupo hasta que vence `session.timeout.ms`, fijado en 10000.

**Qué cambia de una corrida a otra.** Cuántos pagos se repiten depende del momento exacto en que se mata el consumidor. Se repiten tantos pagos como líneas `[OK]` alcanzaron a salir después del último `[INFO] Confirmado`. En el RECORRIDO fueron 3. En las pruebas salieron 2 o 3 en la Mac y 4 en Windows. Depende de cuántos pagos alcanzan a procesarse entre que se presiona Enter y el proceso muere. Si el alumno espera de más y sale la quinta línea, el consumidor confirma de nuevo y ya no hay repetidos de ese lote. También cambia la partición que se lee primero. En R2 fue la 2, en R3 y R4 fue la 0. Por eso la cuenta con saldo de más puede ser cualquiera de las tres. Los CONSUMER-ID también cambian.

Lo que siempre debe coincidir es esto. El CURRENT-OFFSET de la partición que se estaba leyendo es igual al offset del último `[INFO] Confirmado`. El primer offset que procesa al reiniciar en esa partición es ese mismo número. La cantidad de pagos aplicados más de una vez es igual a los `[OK]` que salieron después de esa confirmación. La lista de pagos sin aplicar queda en 0.

**Qué preguntar al grupo.**
- `[INFO] Confirmado partición=2 offset=5` aparece después de procesar el offset 4. ¿Por qué el número confirmado es 5 y no 4?
- ¿Por qué el guion en CURRENT-OFFSET de las particiones 0 y 1 no provoca ningún problema al reiniciar?
- Si el consumidor hubiera muerto justo después de una confirmación, ¿cuántos pagos se habrían repetido?

### Paso 3. Repetir la falla con confirmación automática

**Predicción correcta.** Con confirmación automática, librdkafka confirma cada segundo el offset de lo que ya entregó a la aplicación, aunque la aplicación siga procesando. Con 8 s por pago, el offset del pago en curso queda confirmado antes de que el pago se aplique. Si el consumidor muere en ese momento, al reiniciar el grupo sigue desde el pago siguiente y el pago en curso se pierde. No hay repetidos. Hay un pago sin aplicar y su cuenta queda con saldo de menos.

**Salida real.**

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute

GROUP           TOPIC           PARTITION  NEW-OFFSET
saldos-act05    pagos-act05     2          0
saldos-act05    pagos-act05     0          0
saldos-act05    pagos-act05     1          0
```

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 0. Ctrl+C para detener.
[INFO] Confirmación automática
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=0 id=a0500000-0000-4000-8000-000000000002 cuenta=CTA-1002 monto=110000.00 saldo=110000.00
[INFO] Confirmado automático partición=0 offset=1
```

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          2               14              12              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          0               13              13              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          0               13              13              rdkafka-0ecd777c-51fb-4818-b0bf-b7128ac6bec3 /10.244.0.1     rdkafka
(impresos 1, confirmados 2)
```

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 1. Ctrl+C para detener.
[INFO] Confirmación automática
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=2 id=a0500000-0000-4000-8000-000000000007 cuenta=CTA-1002 monto=51000.00 saldo=161000.00
```

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00      976000.00     -116000.00
CTA-1010        991000.00      991000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 1
  a0500000-0000-4000-8000-000000000005 CTA-1002 116000.00
```

Había 1 pago impreso y 2 confirmados en la partición 0. El pago del offset 1 estaba en curso cuando murió. Al reiniciar se empezó en el offset 2, y ese pago nunca se aplicó.

**Cómo se ve en la sala.** El describe muestra el cambio entre 1 y 2 s después de empezar el pago, y desde ahí quedan de 6 a 7 s para matar. En el RECORRIDO y en las pruebas se logró la pérdida en el primer intento. La línea `Confirmado automático` sale recién cuando el consumidor pide el siguiente evento, así que la confirmación que causa la pérdida no se ve en la Ventana 2. El describe sí la muestra. Si el alumno llega tarde y sale otra línea `[OK]`, no reinicia nada. Repite el describe con el pago siguiente.

**Qué cambia de una corrida a otra.** La partición que se lee primero, el pago que se pierde y la cuenta afectada. Debe coincidir que la suma de CURRENT-OFFSET al matar supere en 1 a las líneas `[OK]`, que haya exactamente 1 pago sin aplicar y 0 repetidos, y que el pago perdido sea el que venía después del último `[OK]` de esa partición.

**Qué preguntar al grupo.**
- ¿Qué offset confirmó el grupo y qué pago había terminado la aplicación en ese momento?
- ¿Por qué aquí no se repitió nada y en el paso 2 sí?
- ¿Cuál de los dos resultados es peor para una entidad que registra pagos?

### Paso 4. Saltar los pagos ya aplicados

**Predicción correcta.** Con el punto 1 resuelto, el consumidor consulta el libro antes de aplicar. Los pagos que vuelve a recibir al reiniciar ya tienen su Id en el libro, se saltan con una línea `[INFO]` y los saldos quedan exactos. Los pagos se siguen recibiendo dos veces. Lo que cambia es que no se aplican dos veces.

**Solución del punto 1.** Copiado de `practicas/ACT-05-fallas-sin-perder-pagos/restaurar/Procesador.cs`.

```
        // Punto 1, inicio
        if (_libro.YaAplicado(pago.Id))
        {
            _salida.Normal($"[INFO] {donde} id={pago.Id} ya estaba aplicado, se salta");
            return true;
        }
        // Punto 1, fin
```

`YaAplicado` es el método público de `LibroDeSaldos.cs` que el alumno debe encontrar. El libro guarda el saldo y el Id del pago en la misma escritura, por eso la consulta es confiable.

**Salida real.**

```
$ bash bin/compilar.sh consumidor-saldos
[OK] consumidor-saldos compilado en apps/consumidor-saldos
```

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
saldos-act05    pagos-act05     0          5               14              9               rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     1          0               13              13              rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
saldos-act05    pagos-act05     2          0               13              13              rdkafka-8c665bce-b3be-44b8-8902-d790e43bf005 /10.244.0.1     rdkafka
```

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 8. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[INFO] partición=0 offset=5 id=a0500000-0000-4000-8000-000000000016 ya estaba aplicado, se salta
[INFO] partición=0 offset=6 id=a0500000-0000-4000-8000-000000000021 ya estaba aplicado, se salta
[INFO] partición=0 offset=7 id=a0500000-0000-4000-8000-000000000023 ya estaba aplicado, se salta
[OK] partición=0 offset=8 id=a0500000-0000-4000-8000-000000000025 cuenta=CTA-1002 monto=53000.00 saldo=702000.00
[OK] partición=0 offset=9 id=a0500000-0000-4000-8000-000000000028 cuenta=CTA-1002 monto=86000.00 saldo=788000.00
[INFO] Confirmado partición=0 offset=10
```

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt
cuenta           esperado           real     diferencia
CTA-1001        688000.00      688000.00           0.00
CTA-1002       1092000.00     1092000.00           0.00
CTA-1010        991000.00      991000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 0
```

El RECORRIDO no muestra la terminal del primer arranque de este paso. El reinicio dice que había 8 pagos aplicados y el describe dice 5 confirmados en la partición 0, así que el último offset impreso antes de matar fue el 7.

**Qué cambia de una corrida a otra.** Igual que en el paso 2, cuántos pagos se saltan depende del momento en que se mata el consumidor. En el RECORRIDO fueron 3. En la Mac salieron 2 o 3 y en Windows 4. La partición y la cuenta también pueden cambiar. Debe coincidir que los pagos saltados son los offsets desde el CURRENT-OFFSET hasta el último `[OK]` impreso antes de matar, que el texto de la línea depende de lo que escribió el alumno y que `saldos.sh` termina con las dos listas en 0 y las tres diferencias en `0.00`.

**Qué preguntar al grupo.**
- ¿Kafka entregó menos veces los pagos esta vez? ¿Qué cambió entonces?
- ¿Por qué el método devuelve `true` al saltar un pago?
- Si repitieras el paso 3 con este código, ¿el pago perdido aparecería?

### Paso 5. Publicar pagos mezclados con eventos inválidos

**Predicción correcta.** `act05-mezcla.txt` tiene 13 líneas, 10 pagos válidos y 3 inválidos. Uno no trae monto, otro no es JSON y otro tiene la cuenta en null. El consumidor actual procesa hasta el primer inválido de la partición que lea primero, imprime `[ERROR]`, confirma lo anterior y se detiene. El inválido no queda confirmado, así que el lag no llega a cero.

**Salida real.**

```
$ cli/kafka-console-producer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05 --reader-property parse.key=true --reader-property 'key.separator=|' < datos/act05-mezcla.txt
$ dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion practicas/ACT-05-fallas-sin-perder-pagos/mi-consumidor.json
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 40. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[OK] partición=0 offset=14 id=a0500000-0000-4000-8000-000000000044 cuenta=CTA-1002 monto=102000.00 saldo=1194000.00
[ERROR] Evento inválido en partición=0 offset=15. Motivo, falta monto. El consumidor se detiene.
[INFO] Confirmado partición=0 offset=15
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
(código de salida 1)
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          15              18              3               -               -               -
saldos-act05    pagos-act05     1          13              17              4               -               -               -
saldos-act05    pagos-act05     2          13              18              5               -               -               -
```

**Qué cambia de una corrida a otra.** El inválido donde se detiene depende de la partición que lee primero. Puede ser `falta monto` en la 0, `no es JSON` en la 1 o `cuenta en null` en la 2, y el lag de cada partición cambia con eso. Debe coincidir que el CURRENT-OFFSET de la partición que se detuvo es igual al offset del evento inválido, que la confirmación cubre lo anterior y no el inválido, y que el consumidor se cierra solo sin que el alumno presione Ctrl+C.

**Qué preguntar al grupo.**
- El consumidor confirmó `offset=15`. ¿Ese offset es el del inválido o el siguiente?
- ¿Qué pasa si lo arrancas de nuevo sin cambiar el código?
- ¿Por qué detener todo el consumo por un solo evento mal formado es un problema en producción?

### Paso 6. Apartar los inválidos en el topic de errores

**Predicción correcta.** Llegan 3 eventos al topic de errores, uno por cada inválido de `act05-mezcla.txt`, con los motivos `falta monto`, `no es JSON` y `cuenta en null`. Cada uno lleva la misma clave y el mismo valor original. El consumidor sigue con los pagos válidos y, al cerrar con Ctrl+C, confirma los que tenía pendientes.

**Solución del punto 2.** Copiado de `practicas/ACT-05-fallas-sin-perder-pagos/restaurar/Procesador.cs`.

```
            // Punto 2, inicio
            var apartado = new Message<string, string>
            {
                Key = evento.Message.Key,
                Value = evento.Message.Value,
                Headers = new Headers { { "motivo", Encoding.UTF8.GetBytes(motivo) } },
            };
            _productorErrores.ProduceAsync(_topicErrores, apartado).GetAwaiter().GetResult();
            _salida.Normal($"[INFO] Evento inválido en {donde}. Motivo, {motivo}. Publicado en {_topicErrores}");
            return true;
            // Punto 2, fin
```

`GetAwaiter().GetResult()` espera la entrega antes de seguir. Así el evento no se confirma en el topic principal sin haber quedado guardado en el de errores.

**Salida real.**

```
[INFO] Leyendo el topic pagos-act05 con el grupo saldos-act05. Pagos ya aplicados en el libro, 41. Ctrl+C para detener.
[INFO] Confirmación manual cada 5 eventos
[INFO] Recibe particiones 0, 1, 2
[INFO] Evento inválido en partición=0 offset=15. Motivo, falta monto. Publicado en pagos-act05-errores
[OK] partición=0 offset=16 id=a0500000-0000-4000-8000-000000000046 cuenta=CTA-1002 monto=62000.00 saldo=1256000.00
[OK] partición=0 offset=17 id=a0500000-0000-4000-8000-000000000049 cuenta=CTA-1002 monto=61000.00 saldo=1317000.00
[OK] partición=1 offset=13 id=a0500000-0000-4000-8000-000000000042 cuenta=CTA-1001 monto=18000.00 saldo=706000.00
[INFO] Evento inválido en partición=1 offset=14. Motivo, no es JSON. Publicado en pagos-act05-errores
...
[INFO] Evento inválido en partición=2 offset=16. Motivo, cuenta en null. Publicado en pagos-act05-errores
[OK] partición=2 offset=17 id=a0500000-0000-4000-8000-000000000050 cuenta=CTA-1010 monto=108000.00 saldo=1187000.00
[INFO] Deteniendo el consumidor
[INFO] Confirmado partición=2 offset=18
[INFO] Entrega particiones 0, 1, 2
[OK] Consumidor cerrado
```

```
$ cli/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:32100 --topic pagos-act05-errores --partition 0 --offset earliest --max-messages 3 --timeout-ms 20000 --formatter-property print.headers=true --formatter-property print.key=true
motivo:falta monto	CTA-1002	{"id":"a0500000-0000-4000-8000-000000000091","cuenta":"CTA-1002","moneda":"COP","fecha":"2026-11-27T12:01:00-05:00"}
motivo:no es JSON	CTA-1001	esto no es un pago
motivo:cuenta en null	CTA-1010	{"id":"a0500000-0000-4000-8000-000000000092","cuenta":null,"monto":5000.00,"moneda":"COP","fecha":"2026-11-27T12:02:00-05:00"}
Processed a total of 3 messages
```

La línea `[INFO] Confirmado` después de `[INFO] Deteniendo el consumidor` es la que deja el lag en cero. En el RECORRIDO quedaban 3 eventos sin llegar a los 5 de una confirmación y se confirmaron al cerrar.

**Qué cambia de una corrida a otra.** El orden de las particiones en la Ventana 2 y, con eso, el orden de los 3 eventos en el topic de errores y el texto de la línea `[INFO]`, que depende de lo que escribió el alumno. Debe coincidir que hay exactamente 3 eventos, cada uno con su encabezado `motivo`, su clave y su valor original sin cambios.

**Qué preguntar al grupo.**
- ¿Por qué se publica el valor original y no un mensaje nuevo que describa el error?
- ¿Qué pasaría si no se esperara la entrega antes de devolver `true`?
- Si el consumidor muriera entre publicar en el topic de errores y confirmar, ¿qué vería alguien que lee `pagos-act05-errores`?

### Paso 7. Revisar el grupo y los saldos finales

**Predicción correcta.** Lag 0 en las tres particiones, el grupo sin miembros activos, las tres diferencias en `0.00` y las dos listas de `saldos.sh` en 0. El libro tiene los saldos de las tres cuentas.

**Salida real.**

```
$ cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --describe --group saldos-act05

Consumer group 'saldos-act05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
saldos-act05    pagos-act05     0          18              18              0               -               -               -
saldos-act05    pagos-act05     1          17              17              0               -               -               -
saldos-act05    pagos-act05     2          18              18              0               -               -               -
$ bash practicas/ACT-05-fallas-sin-perder-pagos/saldos.sh datos/act05-pagos.txt datos/act05-mezcla.txt
cuenta           esperado           real     diferencia
CTA-1001        844000.00      844000.00           0.00
CTA-1002       1317000.00     1317000.00           0.00
CTA-1010       1187000.00     1187000.00           0.00
Pagos aplicados más de una vez, 0
Pagos sin aplicar, 0
$ head -5 practicas/ACT-05-fallas-sin-perder-pagos/mi-saldos.json
{
  "saldos": {
    "CTA-1001": 844000.00,
    "CTA-1002": 1317000.00,
    "CTA-1010": 1187000.00
```

Estos valores no cambian entre corridas si el alumno hizo bien los pasos anteriores.

**Qué preguntar al grupo.**
- El LOG-END-OFFSET suma 53 y en el libro hay 50 pagos. ¿Dónde están los otros 3?
- ¿Por qué los saldos quedan exactos aunque en el paso 4 se recibieron pagos dos veces?

## Errores típicos

**Se mata el consumidor y al reiniciar no imprime nada por varios segundos.**
- Síntoma. El reinicio muestra las tres primeras líneas `[INFO]` y se queda quieto.
- Causa. El consumidor muerto sigue en el grupo hasta que vence `session.timeout.ms`, fijado en 10000 en `mi-consumidor.json`. Mientras tanto el grupo no reparte.
- Solución. Esperar. En el RECORRIDO el primer pago salió a los 8 o 9 s. No hay que reiniciar otra vez.

**El reposicionamiento no deja las particiones en 0.**
- Síntoma. En el paso 3 o en el paso 4 el alumno ejecuta `--reset-offsets` y la salida no muestra la columna NEW-OFFSET con `0`, o el consumidor sigue desde el offset anterior.
- Causa. El grupo todavía tiene un miembro. Puede ser un consumidor abierto en la Ventana 2 o uno muerto de golpe hace menos de 10 s. El comando sale con código 0 igual, así que no basta con que no haya error.
- Solución. Detener el consumidor con Ctrl+C, esperar 10 s y repetir. Se comprueba leyendo NEW-OFFSET.

```
cli/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:32100 --reset-offsets --group saldos-act05 --topic pagos-act05 --to-earliest --execute
```

**El lag no llega a cero al final.**
- Síntoma. En el paso 7 alguna partición queda con LAG 3 o menos y `verificar.sh` dice que el grupo no confirmó todos los eventos.
- Causa. En el paso 6 el consumidor se mató con la orden de los pasos anteriores, o la consola lo cerró de golpe, y no confirmó los eventos que tenía pendientes. Si tras Ctrl+C no aparece `[OK] Consumidor cerrado`, el cierre no fue ordenado.
- Solución. Esperar 10 s, arrancar de nuevo el consumidor con el comando del paso 6, esperar a que termine y presionar Ctrl+C.

**`pkill` no existe.**
- Síntoma. En Git Bash sobre Windows la orden responde que no encuentra el comando.
- Causa. Git Bash no trae `pkill`.
- Solución. Usar la orden de PowerShell de la guía del alumno.

```
powershell -NoProfile -Command 'Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "dotnet.exe" -and $_.CommandLine -like "*ConsumidorSaldos.dll*" } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }'
```

**En el paso 2 o en el paso 4 no se repite nada.**
- Síntoma. `saldos.sh` sale con las dos listas en 0 en el paso 2, o en el paso 4 no aparece ninguna línea `se salta`.
- Causa. El consumidor murió justo después de una confirmación, o el alumno esperó tanto que terminó de leer todo.
- Solución. En el paso 2, borrar el libro, reposicionar el grupo al inicio como en el paso 3 y repetir, matando con una o dos líneas `[OK]` después de `[INFO] Confirmado`.

**En el paso 4 los pagos se siguen repitiendo.**
- Síntoma. `saldos.sh` vuelve a mostrar pagos aplicados más de una vez.
- Causa. El alumno editó `Procesador.cs` pero no compiló, o compiló con un error y no lo leyó.
- Solución. Compilar y comprobar la línea `[OK] consumidor-saldos compilado en apps/consumidor-saldos` antes de repetir.

```
bash bin/compilar.sh consumidor-saldos
```

**`verificar.sh` dice que un punto tiene la marca COMPLETAR ACT-05.**
- Síntoma. Sale `[ERROR] El punto 1 de Procesador.cs tiene la marca COMPLETAR ACT-05` aunque el código funcione.
- Causa. Quedaron las líneas de comentario con la marca. `verificar.sh` las busca.
- Solución. Borrarlas, dejar los comentarios de inicio y fin, guardar y compilar.

**`preparar.sh` se detiene porque el grupo tiene consumidores conectados.**
- Síntoma. Sale `[ERROR]` diciendo que el grupo `saldos-act05` tiene consumidores conectados.
- Causa. Hay un consumidor abierto o uno muerto de golpe hace menos de 10 s. El script no borra nada a medias.
- Solución. Detenerlo con Ctrl+C, esperar 10 s y repetir.

**El productor de consola se queda 60 s sin responder y termina con error.**
- Síntoma. En el paso 1 el productor no vuelve al prompt.
- Causa. El topic `pagos-act05` no existe, porque no se creó o se escribió mal el nombre. Los topics no se crean solos y la CLI tarda 60 s en avisarlo.
- Solución. Crear el topic con el comando del paso 1 y publicar de nuevo. Si alcanzó a publicar algo, ejecutar `preparar.sh` y empezar otra vez, para no duplicar eventos.

**Un script de Apache falla por la ruta.**
- Síntoma. El alumno llama a un script dentro de `tools/` y el script falla.
- Causa. Los scripts de Apache fallan si la ruta del repositorio tiene espacios.
- Solución. Usar siempre los envoltorios de `cli/`, como en la guía del alumno.

**La CLI avisa que `--property` está obsoleto.**
- Síntoma. El alumno copia un ejemplo antiguo con `--property` y la CLI avisa que la opción está obsoleta.
- Causa. En la CLI 4.2.1 la opción cambió de nombre.
- Solución. Usar `--reader-property` en el productor y `--formatter-property` en el consumidor, como en los pasos 1 y 6.

## Bitácora resuelta

**Predicciones y resultados**

| Paso | Lo que predije | Lo que observé |
|---|---|---|
| 1. Reparto de los pagos entre particiones | | 40 pagos. 14 en la partición 0 (CTA-1002), 13 en la 1 (CTA-1001) y 13 en la 2 (CTA-1010). Cada cuenta en una sola partición |
| 2. Pagos que procesa al reiniciar y saldos | | Reinicia desde el último offset confirmado. Repite los pagos impresos después del último `Confirmado`, 3 en el RECORRIDO. Esa cuenta queda con saldo de más y no falta ninguno |
| 3. Repetidos, perdidos o exactos con confirmación automática | | 0 repetidos y 1 perdido. El pago en curso quedó confirmado antes de aplicarse. Su cuenta queda con saldo de menos |
| 4. Pagos que vuelve a recibir y saldos | | Recibe otra vez los pagos sin confirmar, los salta con `[INFO]` y los saldos quedan exactos |
| 5. Lo que hace el consumidor con el primer inválido | | Imprime `[ERROR]`, confirma lo anterior y se detiene. El inválido queda sin confirmar y hay lag |
| 6. Eventos en el topic de errores y sus motivos | | 3 eventos, `falta monto`, `no es JSON` y `cuenta en null`, con su clave y su valor original |
| 7. Lag final y listas de saldos.sh | | Lag 0 en las tres particiones. Las dos listas en 0 y las tres diferencias en `0.00` |

**Eventos procesados antes y después de la falla**

Valores del RECORRIDO. Los offsets y la partición cambian de una corrida a otra. Debe coincidir que el primer offset procesado al reiniciar es igual al CURRENT-OFFSET de esa partición.

| Paso | Confirmación | Último offset impreso antes de matar | CURRENT-OFFSET al matar | Primer offset procesado al reiniciar | Pagos repetidos o sin aplicar |
|---|---|---|---|---|---|
| 2 | Manual cada 5 | Partición 2, offset 7 | Partición 2 en 5, particiones 0 y 1 sin confirmar | Partición 2, offset 5 | 3 repetidos (offsets 5, 6 y 7), CTA-1010 con 142000 de más |
| 3 | Automática cada 1 s | Partición 0, offset 0 | Partición 0 en 2, particiones 1 y 2 en 0 | Partición 0, offset 2 | 1 sin aplicar (offset 1), CTA-1002 con 116000 de menos |
| 4 | Manual cada 5 | Partición 0, offset 7 | Partición 0 en 5, particiones 1 y 2 en 0 | Partición 0, offset 5 | 3 recibidos otra vez y saltados, saldos exactos |

**Comparación entre ambos modos de confirmación.** La confirmación manual se hace después de procesar, cada 5 pagos. Confirma tarde, así que una caída entre dos confirmaciones repite pagos pero no pierde ninguno. La automática confirma cada segundo lo que el cliente ya entregó a la aplicación, aunque no esté procesado. Confirma antes de tiempo, así que una caída puede perder el pago en curso. El paso 2 muestra repetidos y el paso 3 muestra la pérdida.

**Ajuste aplicado.** En el punto 1 se consulta `_libro.YaAplicado(pago.Id)` y, si ya está, se imprime un `[INFO]` y se devuelve `true` sin aplicar. En el punto 2 se publica en `_topicErrores` con `_productorErrores` un mensaje con la misma clave, el mismo valor y el encabezado `motivo`, se espera la entrega, se imprime un `[INFO]` y se devuelve `true`. El código está en los pasos 4 y 6 de esta guía.

**Salidas de la CLI.** Son las de la sección Paso a paso. El alumno debe pegar las suyas, no estas.

**Preguntas**

1. ¿Por qué en el paso 2 se repitieron pagos y en el paso 3 pasó otra cosa? Apóyate en CURRENT-OFFSET.
   En el paso 2 CURRENT-OFFSET quedó detrás de lo procesado, 5 contra 8 pagos aplicados, y al reiniciar se volvió a leer desde 5. En el paso 3 CURRENT-OFFSET quedó delante, 2 contra 1 pago impreso, y al reiniciar se saltó el pago del offset 1.
2. ¿Por qué el punto 1 evita que un duplicado altere el saldo y por qué no resuelve lo que viste en el paso 3?
   El libro guarda el saldo y el Id en la misma escritura, así que un pago aplicado siempre tiene su Id registrado y se puede saltar. En el paso 3 el pago perdido nunca llegó al libro y Kafka no lo vuelve a entregar, porque su offset ya está confirmado. Para no perder hay que confirmar después de procesar.
3. ¿Por qué el consumidor del paso 5 se detendría otra vez en el mismo evento si lo arrancaras sin cambiar el código?
   Porque confirma lo anterior al inválido y no el inválido. Al reiniciar, el grupo entrega de nuevo ese evento y el código vuelve a detenerse.
4. ¿Por qué al final se detiene el consumidor con Ctrl+C y no matándolo de golpe?
   Con Ctrl+C el consumidor confirma los eventos procesados que no llegaban a 5 antes de cerrar. Si muere de golpe esos eventos quedan sin confirmar y el lag no llega a cero.

## Criterio de logro

**Entregable.** Registro de los eventos procesados antes y después de la falla, comparación entre ambos modos de confirmación, el ajuste aplicado al procesamiento y las salidas de la CLI del topic principal y del topic de errores.

**Criterio de logro.** El registro identifica los eventos reprocesados, tras el ajuste reprocesar no altera el resultado, los eventos inválidos aparecen en el topic de errores y el grupo de consumidores termina con lag en cero.

`verificar.sh` no cambia nada. Revisa que los dos puntos de `Procesador.cs` no tengan la marca, que el topic tenga los 53 eventos, que cada cuenta tenga su saldo esperado, que los 50 pagos válidos estén aplicados una sola vez, que el topic de errores tenga los 3 inválidos con su motivo y que el grupo esté sin miembros y con lag 0. La bitácora completa la parte que el script no puede ver, que es la identificación de los reprocesados y la comparación de los dos modos.

```
$ bash practicas/ACT-05-fallas-sin-perder-pagos/verificar.sh
[OK] El punto 1 de Procesador.cs está resuelto
[OK] El punto 2 de Procesador.cs está resuelto
[OK] El topic pagos-act05 tiene los 40 eventos de act05-pagos.txt y los 13 de act05-mezcla.txt
[OK] CTA-1001 tiene el saldo esperado, 844000.00
[OK] CTA-1002 tiene el saldo esperado, 1317000.00
[OK] CTA-1010 tiene el saldo esperado, 1187000.00
[OK] Los 50 pagos válidos están aplicados una sola vez
[OK] pagos-act05-errores tiene los 3 eventos inválidos con su motivo (falta monto;no es JSON;cuenta en null)
[OK] El grupo saldos-act05 no tiene consumidores conectados
[OK] El grupo saldos-act05 confirmó los 53 eventos (lag 0)

[OK] ACT-05 completa
exit=0
```

## Si el grupo se atrasa

- El paso 3 es el más lento, porque cada pago tarda 8 s y hay que acertar el momento. Si falta tiempo, muéstralo en pantalla con la salida del RECORRIDO y que el alumno complete su fila de la bitácora con esos valores.
- El paso 5 se puede mostrar en pantalla. Lo importante es la línea `[ERROR]` y el lag del describe.
- Los pasos 2 y 4 no conviene saltarlos. Son la base del registro de reprocesados que pide el criterio de logro.
- Si un alumno no escribe a tiempo el punto 1 o el punto 2, muéstrale el código de esta guía.

`restaurar.sh` deja la práctica en el estado final que comprueba `verificar.sh`. Primero ejecuta `preparar.sh`, que guarda el `Procesador.cs` del alumno en `mi-procesador-anterior.txt` y borra los dos topics, el grupo `saldos-act05` y los archivos `mi-*.json`. Por eso se pierde el libro de saldos y todo lo publicado en la práctica. Después copia la plantilla a `mi-consumidor.json`, pone la versión completa de `Procesador.cs`, compila, crea los dos topics, publica los dos archivos de datos y arranca el consumidor sin demora y confirmando de a un evento hasta llegar a lag 0. Al final lo detiene y espera a que el grupo quede sin miembros. Como `preparar.sh`, se detiene si el grupo tiene un consumidor conectado. Úsalo cuando el alumno no alcance a terminar y deba seguir con ACT-06, que usa este mismo consumidor con los dos puntos completos. La salida de `restaurar.sh` no está en el RECORRIDO. Su última línea esperada es `[OK] ACT-05 restaurada en su estado final`.

```
bash practicas/ACT-05-fallas-sin-perder-pagos/restaurar.sh
```
