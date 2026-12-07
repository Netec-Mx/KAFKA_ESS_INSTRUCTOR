using System.Runtime.InteropServices;
using System.Text.Json;
using Confluent.Kafka;
using ConsumidorSaldos;
using Microsoft.Extensions.Configuration;
using Pagos.Kafka;

// Ejemplo de uso, desde la raíz del repo
//   dotnet apps/consumidor-saldos/ConsumidorSaldos.dll --configuracion <carpeta de la práctica>/mi-consumidor.json
// El libro de saldos queda en mi-saldos.json, en la misma carpeta del archivo de configuración.
Salida.UsarUtf8();
var salida = new Salida();
IConfiguration configuracion;
int demoraMs;
int confirmarCada;
LibroDeSaldos libro;
try
{
    configuracion = ConfiguracionKafka.Cargar(args);
    salida = new Salida(configuracion["Aplicacion:Nombre"]);
    if (ConfiguracionKafka.InformarPendientes(configuracion))
    {
        return 2;
    }

    demoraMs = ConfiguracionKafka.Entero(configuracion, "Aplicacion:DemoraMs", porDefecto: 0);
    confirmarCada = Math.Max(1, ConfiguracionKafka.Entero(configuracion, "Aplicacion:ConfirmarCada", porDefecto: 1));
    var archivo = configuracion["configuracion"];
    var carpeta = archivo is null ? "." : Path.GetDirectoryName(Path.GetFullPath(archivo))!;
    libro = LibroDeSaldos.Abrir(Path.Combine(carpeta, "mi-saldos.json"));
}
catch (ConfiguracionInvalidaException ex)
{
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}
catch (JsonException ex)
{
    salida.Error($"[ERROR] mi-saldos.json no es un libro de saldos válido. {ex.Message}");
    return 2;
}

var topic = configuracion["Aplicacion:Topic"];
var topicErrores = configuracion["Aplicacion:TopicErrores"];
if (string.IsNullOrWhiteSpace(topic) || string.IsNullOrWhiteSpace(topicErrores))
{
    salida.Error("[ERROR] Faltan Aplicacion:Topic o Aplicacion:TopicErrores en la configuración.");
    return 2;
}

using var cancelacion = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancelacion.Cancel();
};
using var alTerminar = PosixSignalRegistration.Create(PosixSignal.SIGTERM, contexto =>
{
    contexto.Cancel = true;
    cancelacion.Cancel();
});

var configKafka = new ConsumerConfig(ConfiguracionKafka.Propiedades(configuracion));
// Sin fijarla, enable.auto.commit es true en Confluent.Kafka.
var automatica = configKafka.EnableAutoCommit ?? true;
var porConfirmar = new Dictionary<TopicPartition, Offset>();
var sinConfirmar = 0;

var registro = new RegistroKafka(salida);
IConsumer<string, string> clienteConsumidor;
IProducer<string, string> clienteProductor;
try
{
    clienteConsumidor = new ConsumerBuilder<string, string>(configKafka)
        .SetLogHandler((_, mensaje) => registro.AlRecibirLog(mensaje))
        .SetErrorHandler((_, error) => registro.AlRecibirError(error))
        // Solo informa las confirmaciones automáticas, cuando el consumidor vuelve a pedir eventos.
        .SetOffsetsCommittedHandler((_, confirmados) =>
        {
            foreach (var c in confirmados.Offsets.Where(c => c.Offset >= 0 && !c.Error.IsError))
            {
                salida.Normal($"[INFO] Confirmado automático partición={c.Partition.Value} offset={c.Offset.Value}");
            }
        })
        .SetPartitionsAssignedHandler((_, particiones) =>
            salida.Normal($"[INFO] Recibe particiones {Salida.Particiones(particiones.Select(p => p.Partition.Value))}"))
        .SetPartitionsRevokedHandler((c, particiones) =>
        {
            Confirmar(c);
            salida.Normal($"[INFO] Entrega particiones {Salida.Particiones(particiones.Select(p => p.Partition.Value))}");
        })
        .Build();
    clienteProductor = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = configKafka.BootstrapServers,
            EnableIdempotence = true,
            Partitioner = Partitioner.Murmur2Random,
            MessageTimeoutMs = 30000,
        })
        .SetLogHandler((_, mensaje) => registro.AlRecibirLog(mensaje))
        .SetErrorHandler((_, error) => registro.AlRecibirError(error))
        .Build();
}
catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
{
    salida.Error($"[ERROR] {ex.Message}");
    return 2;
}

using var consumidor = clienteConsumidor;
using var productorErrores = clienteProductor;
var procesador = new Procesador(libro, productorErrores, topicErrores, demoraMs, salida);

consumidor.Subscribe(topic);
salida.Normal($"[INFO] Leyendo el topic {topic} con el grupo {configKafka.GroupId}. Pagos ya aplicados en el libro, {libro.CantidadAplicados}. Ctrl+C para detener.");
salida.Normal(automatica ? "[INFO] Confirmación automática" : $"[INFO] Confirmación manual cada {confirmarCada} eventos");

var codigo = 0;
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

        if (!procesador.Procesar(evento))
        {
            codigo = 1;
            break;
        }

        if (!automatica)
        {
            // Solo se confirma lo ya procesado, es decir, el offset del siguiente evento.
            porConfirmar[evento.TopicPartition] = evento.Offset + 1;
            sinConfirmar++;
            if (sinConfirmar >= confirmarCada)
            {
                Confirmar(consumidor);
            }
        }
    }
}
catch (OperationCanceledException)
{
    salida.Normal("[INFO] Deteniendo el consumidor");
}
catch (ProduceException<string, string> ex)
{
    salida.Error($"[ERROR] No se pudo publicar en {topicErrores}. {ex.Error.Code}. {ex.Error.Reason}");
    codigo = 1;
}
catch (GuardadoFallidoException ex)
{
    // El pago que no quedó en el libro no se confirma. Se vuelve a leer al reiniciar.
    salida.Error($"[ERROR] {ex.Message}");
    codigo = 1;
}
finally
{
    // Antes de salir se confirma lo procesado que aún no llegó a la cuenta.
    Confirmar(consumidor);
    consumidor.Close();
}

registro.InformarRepetidos();
salida.Normal("[OK] Consumidor cerrado");
return codigo;

void Confirmar(IConsumer<string, string> cliente)
{
    if (porConfirmar.Count == 0)
    {
        return;
    }

    try
    {
        var lista = porConfirmar.Select(p => new TopicPartitionOffset(p.Key, p.Value)).OrderBy(p => p.Partition.Value).ToList();
        cliente.Commit(lista);
        foreach (var c in lista)
        {
            salida.Normal($"[INFO] Confirmado partición={c.Partition.Value} offset={c.Offset.Value}");
        }
    }
    catch (KafkaException ex)
    {
        salida.Error($"[ERROR] No se pudo confirmar. {ex.Error.Code}. {ex.Error.Reason}");
    }

    porConfirmar.Clear();
    sinConfirmar = 0;
}
