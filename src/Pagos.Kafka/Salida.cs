using System.Text;

namespace Pagos.Kafka;

/// <summary>
/// Escribe en la terminal. Si hay un nombre, va al inicio de cada línea para
/// distinguir varias terminales. Sin nombre, las líneas salen tal cual.
/// </summary>
public sealed class Salida(string? nombre = null)
{
    /// <summary>
    /// Fija la salida en UTF-8, sin marca de orden de bytes. En Windows, por defecto sale
    /// en la página de códigos de la consola y las tildes pueden cambiar.
    /// </summary>
    public static void UsarUtf8() => Console.OutputEncoding = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);

    public string Linea(string texto) => string.IsNullOrWhiteSpace(nombre) ? texto : $"{nombre.Trim()} {texto}";

    public void Normal(string texto) => Console.WriteLine(Linea(texto));

    public void Error(string texto) => Console.Error.WriteLine(Linea(texto));

    /// <summary>Lista de particiones de menor a mayor, por ejemplo "0, 2", o "ninguna".</summary>
    public static string Particiones(IEnumerable<int> particiones)
    {
        var lista = string.Join(", ", particiones.Order());
        return lista.Length == 0 ? "ninguna" : lista;
    }
}
