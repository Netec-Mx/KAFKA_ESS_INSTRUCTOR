# Guías del relator

Material exclusivo del instructor. Esta carpeta no se entrega a los alumnos.

Cada práctica tiene dos archivos. La guía del relator sigue los mismos pasos y la misma numeración que
la guía del alumno, con la predicción correcta, la salida real, preguntas para el grupo, errores típicos
y la bitácora resuelta. El recorrido verificado tiene las salidas completas de una corrida real y las
notas de cada caso.

| Orden | Práctica | Minutos | Guía del relator | Recorrido verificado |
|---|---|---|---|---|
| 1 | ACT-01 Recorrer el registro de eventos con la CLI | 45 | [GUIA-RELATOR.md](ACT-01/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-01/RECORRIDO.md) |
| 2 | ACT-02 Comprobar el efecto de claves, particiones y grupos de consumidores | 67 | [GUIA-RELATOR.md](ACT-02/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-02/RECORRIDO.md) |
| 3 | ACT-03 Conectar un productor C#/.NET con un consumidor C#/.NET | 50 | [GUIA-RELATOR.md](ACT-03/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-03/RECORRIDO.md) |
| 4 | ACT-04 Escalar el consumo y estimar el número de particiones | 44 | [GUIA-RELATOR.md](ACT-04/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-04/RECORRIDO.md) |
| 5 | ACT-05 Provocar fallas en el consumidor sin perder pagos | 63 | [GUIA-RELATOR.md](ACT-05/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-05/RECORRIDO.md) |
| 6 | ACT-06 Publicar desde un sistema legado por HTTP | 25 | [GUIA-RELATOR.md](ACT-06/GUIA-RELATOR.md) | [RECORRIDO.md](ACT-06/RECORRIDO.md) |

ACT-03 trae además `valores-efectivos.cs`, una demostración opcional para el relator. Muestra los
valores que el cliente aplica a acks y enable.idempotence cuando no se fijan. Se ejecuta desde
`soluciones/ACT-03` con `dotnet run valores-efectivos.cs`.
