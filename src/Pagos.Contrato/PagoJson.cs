using System.Diagnostics.CodeAnalysis;
using System.Text.Json;

namespace Pagos.Contrato;

/// <summary>Convierte un <see cref="Pago"/> a JSON en camelCase y de vuelta.</summary>
public static class PagoJson
{
    private static readonly JsonSerializerOptions Opciones = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        // Un JSON al que le falte un campo, o que traiga null en un campo no anulable, se rechaza.
        RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true,
    };

    private static readonly string[] Campos = ["id", "cuenta", "monto", "moneda", "fecha"];

    public static string Serializar(Pago pago) => JsonSerializer.Serialize(pago, Opciones);

    /// <summary>
    /// Intenta leer un pago. No lanza excepción. Devuelve false si el texto está vacío,
    /// no es JSON o no cumple el contrato.
    /// </summary>
    public static bool Deserializar(string? json, [NotNullWhen(true)] out Pago? pago)
    {
        pago = null;
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            pago = JsonSerializer.Deserialize<Pago>(json, Opciones);
        }
        catch (JsonException)
        {
            return false;
        }

        return pago is not null;
    }

    /// <summary>
    /// Dice por qué un texto no es un pago válido. Se usa después de que
    /// <see cref="Deserializar"/> devolvió false.
    /// </summary>
    public static string MotivoDeRechazo(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return "valor vacío";
        }

        try
        {
            using var documento = JsonDocument.Parse(json);
            if (documento.RootElement.ValueKind != JsonValueKind.Object)
            {
                return "no es un objeto JSON";
            }

            foreach (var campo in Campos)
            {
                if (!documento.RootElement.TryGetProperty(campo, out var valor))
                {
                    return $"falta {campo}";
                }

                if (valor.ValueKind == JsonValueKind.Null)
                {
                    return $"{campo} en null";
                }
            }
        }
        catch (JsonException)
        {
            return "no es JSON";
        }

        return "un campo tiene un tipo que no corresponde";
    }
}
