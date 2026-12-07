using System.Text.Json;
using Pagos.Contrato;

namespace ConsumidorSaldos;

/// <summary>
/// Saldos por cuenta e Id de los pagos aplicados, guardados en un archivo JSON.
/// Cada pago aplicado agrega una entrada a la lista, aunque su Id ya esté.
/// </summary>
public sealed class LibroDeSaldos
{
    private static readonly JsonSerializerOptions Opciones = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
    };

    private readonly string _ruta;
    private readonly Contenido _contenido;
    private readonly HashSet<Guid> _ids;

    private LibroDeSaldos(string ruta, Contenido contenido)
    {
        _ruta = ruta;
        _contenido = contenido;
        _ids = [.. contenido.Aplicados];
    }

    /// <summary>Abre el libro. Si el archivo no existe, empieza vacío.</summary>
    public static LibroDeSaldos Abrir(string ruta) =>
        new(ruta, File.Exists(ruta)
            ? JsonSerializer.Deserialize<Contenido>(File.ReadAllText(ruta), Opciones) ?? new Contenido()
            : new Contenido());

    public int CantidadAplicados => _contenido.Aplicados.Count;

    public bool YaAplicado(Guid id) => _ids.Contains(id);

    /// <summary>Suma el pago al saldo de su cuenta, guarda el libro y devuelve el saldo nuevo.</summary>
    public decimal Aplicar(Pago pago)
    {
        var saldo = _contenido.Saldos.GetValueOrDefault(pago.Cuenta) + pago.Monto;
        _contenido.Saldos[pago.Cuenta] = saldo;
        _contenido.Aplicados.Add(pago.Id);
        _ids.Add(pago.Id);
        Guardar();
        return saldo;
    }

    /// <summary>
    /// Escribe un archivo temporal y después lo renombra. Si el proceso muere en medio,
    /// queda el libro anterior completo y nunca uno a medias. Si no se puede guardar,
    /// lanza GuardadoFallidoException.
    /// </summary>
    private void Guardar()
    {
        var temporal = _ruta + ".tmp";
        try
        {
            File.WriteAllText(temporal, JsonSerializer.Serialize(_contenido, Opciones));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new GuardadoFallidoException($"No se pudo guardar {Path.GetFileName(_ruta)}. {ex.Message}", ex);
        }

        ReemplazoDeArchivo.Reemplazar(temporal, _ruta);
    }

    private sealed class Contenido
    {
        public SortedDictionary<string, decimal> Saldos { get; set; } = [];

        public List<Guid> Aplicados { get; set; } = [];
    }
}
