using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Configuration;

namespace Pagos.Kafka;

/// <summary>Carga la configuración por capas y entrega la sección Kafka lista para el cliente.</summary>
public static class ConfiguracionKafka
{
    /// <summary>Marca de las plantillas. Un valor igual a esta marca aún no se ha completado.</summary>
    public const string Marca = "COMPLETAR";

    private const string OpcionArchivo = "configuracion";
    private const string ClaveBootstrap = "Kafka:bootstrap.servers";

    /// <summary>
    /// Lee appsettings.json desde la carpeta del ejecutable. Encima va el archivo de
    /// --configuracion, si se indica, y encima la línea de comandos, que puede
    /// sobrescribir cualquier valor, por ejemplo --Aplicacion:Topic=otro.
    /// La ruta de --configuracion es relativa a la carpeta donde se ejecuta el comando.
    /// </summary>
    /// <exception cref="ConfiguracionInvalidaException">El archivo no existe o no es un JSON válido.</exception>
    public static IConfiguration Cargar(string[] args)
    {
        if (args.LastOrDefault() == $"--{OpcionArchivo}")
        {
            throw new ConfiguracionInvalidaException($"Falta el nombre del archivo después de --{OpcionArchivo}.");
        }

        var constructor = new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json", optional: false);

        var archivo = new ConfigurationBuilder().AddCommandLine(args).Build()[OpcionArchivo];
        if (archivo is not null)
        {
            if (!File.Exists(archivo))
            {
                throw new ConfiguracionInvalidaException($"No existe el archivo de configuración {archivo}.");
            }

            constructor.AddJsonStream(new MemoryStream(File.ReadAllBytes(archivo)));
        }

        try
        {
            return constructor.AddCommandLine(args).Build();
        }
        catch (Exception ex) when (ex is JsonException or FormatException)
        {
            throw new ConfiguracionInvalidaException($"El archivo de configuración {archivo} no es un JSON válido. {ex.Message}");
        }
    }

    /// <summary>
    /// Nombres de las propiedades pendientes. Son las que valen exactamente COMPLETAR y
    /// bootstrap.servers cuando no está definida o está vacía.
    /// </summary>
    public static IReadOnlyList<string> Pendientes(IConfiguration configuracion)
    {
        var pendientes = configuracion.AsEnumerable()
            .Where(p => p.Value == Marca)
            .Select(p => p.Key)
            .ToList();

        if (string.IsNullOrWhiteSpace(configuracion[ClaveBootstrap]))
        {
            pendientes.Add(ClaveBootstrap);
        }

        pendientes.Sort(StringComparer.Ordinal);
        return pendientes;
    }

    /// <summary>Imprime un [ERROR] por cada propiedad pendiente. Devuelve true si hay alguna.</summary>
    public static bool InformarPendientes(IConfiguration configuracion)
    {
        var pendientes = Pendientes(configuracion);
        foreach (var nombre in pendientes)
        {
            Console.Error.WriteLine($"[ERROR] Falta completar {nombre}");
        }

        return pendientes.Count > 0;
    }

    /// <summary>
    /// Lee un entero mayor o igual que 0. Si la clave no está o está vacía, usa el valor
    /// por defecto. Sin valor por defecto, la clave es obligatoria.
    /// </summary>
    /// <exception cref="ConfiguracionInvalidaException">El valor no es un entero mayor o igual que 0.</exception>
    public static int Entero(IConfiguration configuracion, string clave, int? porDefecto = null)
    {
        var texto = configuracion[clave];
        if (string.IsNullOrWhiteSpace(texto) && porDefecto is { } valorPorDefecto)
        {
            return valorPorDefecto;
        }

        return int.TryParse(texto, NumberStyles.None, CultureInfo.InvariantCulture, out var valor)
            ? valor
            : throw new ConfiguracionInvalidaException($"{clave} debe ser un entero mayor o igual que 0.");
    }

    /// <summary>
    /// La sección Kafka completa, con los nombres reales de librdkafka. Una propiedad
    /// con valor vacío se omite, así se puede quitar desde la línea de comandos, por
    /// ejemplo --Kafka:partitioner=
    /// </summary>
    public static Dictionary<string, string> Propiedades(IConfiguration configuracion) =>
        configuracion.GetSection("Kafka").GetChildren()
            .Where(p => !string.IsNullOrEmpty(p.Value))
            .ToDictionary(p => p.Key, p => p.Value!);
}

/// <summary>La configuración no se pudo leer. El mensaje es para el usuario.</summary>
public sealed class ConfiguracionInvalidaException(string mensaje) : Exception(mensaje);
