using System.Globalization;
using System.Runtime.InteropServices;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Pagos.Contrato;
using Pagos.Kafka;

// Ejemplo de uso
//   dotnet run -- --configuracion mi-consumidor.json --Aplicacion:Nombre=c1
Salida.UsarUtf8();
var salida = new Salida();
IConfiguration configuracion;
int demoraMs;
try
{
    configuracion = ConfiguracionKafka.Cargar(args);
    salida = new Salida(configuracion["Aplicacion:Nombre"]);
    if (ConfiguracionKafka.InformarPendientes(configuracion))
    {
        return 2;
    }

    demoraMs = ConfiguracionKafka.Entero(configuracion, "Aplicacion:DemoraMs", porDefecto: 0);
}
catch (ConfiguracionInvalidaException ex)
{
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}

var configKafka = new ConsumerConfig(ConfiguracionKafka.Propiedades(configuracion));

var topic = configuracion["Aplicacion:Topic"];
if (string.IsNullOrWhiteSpace(topic))
{
    salida.Error("[ERROR] Falta Aplicacion:Topic en la configuración.");
    return 2;
}

using var cancelacion = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    // Se evita que el proceso muera de golpe, para cerrar el consumidor en orden.
    e.Cancel = true;
    cancelacion.Cancel();
};
// SIGTERM llega, por ejemplo, con kill o al detener un servicio. Se cierra igual que con Ctrl+C.
using var alTerminar = PosixSignalRegistration.Create(PosixSignal.SIGTERM, contexto =>
{
    contexto.Cancel = true;
    cancelacion.Cancel();
});

var registro = new RegistroKafka(salida);
IConsumer<string, string> cliente;
try
{
    cliente = new ConsumerBuilder<string, string>(configKafka)
        .SetLogHandler((_, mensaje) => registro.AlRecibirLog(mensaje))
        .SetErrorHandler((_, error) => registro.AlRecibirError(error))
        .SetPartitionsAssignedHandler((_, particiones) =>
            salida.Normal($"[INFO] Recibe particiones {Salida.Particiones(particiones.Select(p => p.Partition.Value))}"))
        .SetPartitionsRevokedHandler((_, particiones) =>
            salida.Normal($"[INFO] Entrega particiones {Salida.Particiones(particiones.Select(p => p.Partition.Value))}"))
        // Pérdida sin aviso, cuando el grupo ya dio por muerto a este consumidor.
        .SetPartitionsLostHandler((_, particiones) =>
            salida.Normal($"[INFO] Pierde particiones {Salida.Particiones(particiones.Select(p => p.Partition.Value))}"))
        .Build();
}
catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
{
    // librdkafka rechazó la configuración antes de conectarse.
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}

using var consumidor = cliente;
consumidor.Subscribe(topic);
salida.Normal($"[INFO] Leyendo el topic {topic} con el grupo {configKafka.GroupId}. Ctrl+C para detener.");

try
{
    while (true)
    {
        ConsumeResult<string, string> evento;
        try
        {
            evento = consumidor.Consume(cancelacion.Token);
        }
        catch (ConsumeException ex)
        {
            salida.Error($"[ERROR] No se pudo leer. {ex.Error.Code}. {ex.Error.Reason}");
            continue;
        }

        if (demoraMs > 0)
        {
            // Simula el tiempo de procesar el pago. No se interrumpe, para no dejarlo a medias.
            Thread.Sleep(demoraMs);
        }

        if (PagoJson.Deserializar(evento.Message.Value, out var pago))
        {
            salida.Normal($"[OK] partición={evento.Partition.Value} offset={evento.Offset.Value} clave={evento.Message.Key} monto={pago.Monto.ToString(CultureInfo.InvariantCulture)} {pago.Moneda}");
        }
        else
        {
            salida.Error($"[ERROR] Evento inválido en partición={evento.Partition.Value} offset={evento.Offset.Value} clave={evento.Message.Key}");
        }
    }
}
catch (OperationCanceledException)
{
    salida.Normal("[INFO] Deteniendo el consumidor");
}
finally
{
    // Close confirma los offsets pendientes y sale del grupo sin esperar al rebalanceo.
    consumidor.Close();
}

registro.InformarRepetidos();
salida.Normal("[OK] Consumidor cerrado");
return 0;
