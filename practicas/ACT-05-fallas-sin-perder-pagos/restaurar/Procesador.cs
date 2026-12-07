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
        }

        // Punto 1, inicio
        if (_libro.YaAplicado(pago.Id))
        {
            _salida.Normal($"[INFO] {donde} id={pago.Id} ya estaba aplicado, se salta");
            return true;
        }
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
