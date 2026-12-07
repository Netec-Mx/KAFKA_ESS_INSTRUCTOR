using System.Collections.Concurrent;
using System.Text.RegularExpressions;
using Confluent.Kafka;

namespace Pagos.Kafka;

/// <summary>
/// Muestra los mensajes y errores de librdkafka una sola vez por tipo.
/// librdkafka reintenta la conexión cada pocos milisegundos y repite el mismo error
/// cientos de veces. Aquí cada error distinto se imprime la primera vez que aparece,
/// y las repeticiones solo se cuentan. Dos mensajes son del mismo tipo si coinciden
/// después de cambiar sus números por #, por ejemplo "after 0ms" y "after 3ms".
/// </summary>
public sealed partial class RegistroKafka(Salida salida)
{
    private readonly ConcurrentDictionary<string, int> _vistos = new();

    public void AlRecibirLog(LogMessage mensaje)
    {
        var marca = mensaje.Level <= SyslogLevel.Error ? "[ERROR]" : "[INFO]";
        Mostrar(marca, $"librdkafka {mensaje.Facility} {mensaje.Message}");
    }

    public void AlRecibirError(Error error)
    {
        Mostrar("[ERROR]", $"Kafka {error.Code}. {error.Reason}");
    }

    /// <summary>Cuántas repeticiones no se imprimieron.</summary>
    public int Repetidos => _vistos.Values.Sum(veces => veces - 1);

    /// <summary>Imprime cuántas repeticiones se omitieron, si hubo alguna.</summary>
    public void InformarRepetidos()
    {
        if (Repetidos > 0)
        {
            salida.Error($"[INFO] librdkafka repitió {Repetidos} veces mensajes ya mostrados");
        }
    }

    private void Mostrar(string marca, string texto)
    {
        var tipo = Numeros().Replace(texto, "#");
        if (_vistos.AddOrUpdate(tipo, 1, (_, veces) => veces + 1) == 1)
        {
            salida.Error($"{marca} {texto}");
        }
    }

    [GeneratedRegex(@"\d+")]
    private static partial Regex Numeros();
}
