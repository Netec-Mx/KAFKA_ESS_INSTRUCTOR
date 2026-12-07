using System.Runtime.InteropServices;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Pagos.Contrato;
using Pagos.Kafka;

// Ejemplo de uso
//   dotnet run -- --configuracion mi-productor.json --Aplicacion:Cantidad=10
// Con Aplicacion:Cantidad en 0 publica sin parar hasta Ctrl+C.
// Con Aplicacion:Semilla los Id y montos se repiten igual en cada corrida.
Salida.UsarUtf8();
var salida = new Salida();
IConfiguration configuracion;
int cantidad;
int intervaloMs;
int? semilla;
try
{
    configuracion = ConfiguracionKafka.Cargar(args);
    if (ConfiguracionKafka.InformarPendientes(configuracion))
    {
        return 2;
    }

    cantidad = ConfiguracionKafka.Entero(configuracion, "Aplicacion:Cantidad");
    intervaloMs = ConfiguracionKafka.Entero(configuracion, "Aplicacion:IntervaloMs", porDefecto: 0);
    semilla = string.IsNullOrWhiteSpace(configuracion["Aplicacion:Semilla"]) ? null : ConfiguracionKafka.Entero(configuracion, "Aplicacion:Semilla");
}
catch (ConfiguracionInvalidaException ex)
{
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}

var configKafka = new ProducerConfig(ConfiguracionKafka.Propiedades(configuracion));

var topic = configuracion["Aplicacion:Topic"];
if (string.IsNullOrWhiteSpace(topic))
{
    salida.Error("[ERROR] Falta Aplicacion:Topic en la configuración.");
    return 2;
}

string[] cuentas = [.. configuracion.GetSection("Aplicacion:Cuentas").GetChildren().Select(c => c.Value!).Where(c => !string.IsNullOrWhiteSpace(c))];
if (cuentas.Length == 0)
{
    salida.Error("[ERROR] Falta Aplicacion:Cuentas en la configuración.");
    return 2;
}

using var cancelacion = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    // Se evita que el proceso muera de golpe, para entregar lo pendiente.
    e.Cancel = true;
    cancelacion.Cancel();
};
using var alTerminar = PosixSignalRegistration.Create(PosixSignal.SIGTERM, contexto =>
{
    contexto.Cancel = true;
    cancelacion.Cancel();
});

var registro = new RegistroKafka(salida);
IProducer<string, string> cliente;
try
{
    cliente = new ProducerBuilder<string, string>(configKafka)
        .SetLogHandler((_, mensaje) => registro.AlRecibirLog(mensaje))
        .SetErrorHandler((_, error) => registro.AlRecibirError(error))
        .Build();
}
catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
{
    // librdkafka rechazó la configuración antes de conectarse.
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}

using var productor = cliente;
salida.Normal(cantidad == 0
    ? $"[INFO] Publicando pagos sin parar en el topic {topic} por {configKafka.BootstrapServers}. Ctrl+C para detener."
    : $"[INFO] Publicando {cantidad} pagos en el topic {topic} por {configKafka.BootstrapServers}");

if (semilla is not null)
{
    salida.Normal($"[INFO] Id y montos fijados con la semilla {semilla}");
}

var azar = semilla is { } valor ? new Random(valor) : Random.Shared;

// Long, porque sin parar no hay un tope conocido.
var entregados = 0L;
while ((cantidad == 0 || entregados < cantidad) && !cancelacion.IsCancellationRequested)
{
    var pago = new Pago(
        Id: semilla is null ? Guid.NewGuid() : IdDe(azar),
        Cuenta: cuentas[entregados % cuentas.Length],
        Monto: azar.Next(1_000, 5_000_000) / 100m,
        Moneda: "COP",
        Fecha: DateTimeOffset.UtcNow);

    try
    {
        var entrega = await productor.ProduceAsync(topic, new Message<string, string>
        {
            Key = pago.Cuenta,
            Value = PagoJson.Serializar(pago),
        });
        entregados++;
        salida.Normal($"[OK] Entregado cuenta={pago.Cuenta} partición={entrega.Partition.Value} offset={entrega.Offset.Value}");
    }
    catch (ProduceException<string, string> ex)
    {
        registro.InformarRepetidos();
        salida.Error($"[ERROR] No se entregó el pago de {pago.Cuenta}. {ex.Error.Code}. {ex.Error.Reason}");
        salida.Normal($"[INFO] {entregados} pagos entregados antes del error");
        return 1;
    }

    if (intervaloMs > 0 && (cantidad == 0 || entregados < cantidad))
    {
        cancelacion.Token.WaitHandle.WaitOne(intervaloMs);
    }
}

if (cancelacion.IsCancellationRequested)
{
    salida.Normal("[INFO] Deteniendo el productor");
}

productor.Flush(TimeSpan.FromSeconds(10));
registro.InformarRepetidos();
salida.Normal($"[OK] {entregados} pagos entregados");
return 0;

// Id con el formato de Guid.NewGuid, tomado del Random con semilla.
static Guid IdDe(Random azar)
{
    var bytes = new byte[16];
    azar.NextBytes(bytes);
    bytes[7] = (byte)((bytes[7] & 0x0F) | 0x40);
    bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);
    return new Guid(bytes);
}
