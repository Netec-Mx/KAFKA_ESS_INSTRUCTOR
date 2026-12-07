using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Pagos.Contrato;
using Pagos.Kafka;

namespace ConsumidorSaldos;

/// <summary>Decide qué hacer con cada evento. Aquí están los dos puntos de la práctica.</summary>
public sealed class Procesador
{
    private readonly LibroDeSaldos _libro;
    private readonly IProducer<string, string> _productorErrores;
    private readonly string _topicErrores;
    private readonly int _demoraMs;
    private readonly Salida _salida;

    public Procesador(LibroDeSaldos libro, IProducer<string, string> productorErrores, string topicErrores, int demoraMs, Salida salida)
    {
        _libro = libro;
        _productorErrores = productorErrores;
        _topicErrores = topicErrores;
        _demoraMs = demoraMs;
        _salida = salida;
    }

    /// <summary>Devuelve true para seguir con el siguiente evento y false para detener el consumidor.</summary>
    public bool Procesar(ConsumeResult<string, string> evento)
    {
        var donde = $"partición={evento.Partition.Value} offset={evento.Offset.Value}";

        if (!PagoJson.Deserializar(evento.Message.Value, out var pago))
        {
            var motivo = PagoJson.MotivoDeRechazo(evento.Message.Value);
            // Punto 2, inicio
            // COMPLETAR ACT-05. Reemplace estas líneas. Publique en _topicErrores con _productorErrores el valor
            // original y el encabezado "motivo", espere la entrega y devuelva true para seguir con el siguiente.
            _salida.Error($"[ERROR] Evento inválido en {donde}. Motivo, {motivo}. El consumidor se detiene.");
            return false;
            // Punto 2, fin
        }

        // Punto 1, inicio
        // COMPLETAR ACT-05. Si _libro ya tiene aplicado el Id de este pago, no lo aplique otra vez.
        // Avise con un [INFO] que lo salta y devuelva true para seguir con el siguiente.
        // Punto 1, fin

        if (_demoraMs > 0)
        {
            // Simula el tiempo de procesar el pago.
            Thread.Sleep(_demoraMs);
        }

        var saldo = _libro.Aplicar(pago);
        _salida.Normal(string.Create(
            CultureInfo.InvariantCulture,
            $"[OK] {donde} id={pago.Id} cuenta={pago.Cuenta} monto={pago.Monto} saldo={saldo}"));
        return true;
    }
}
