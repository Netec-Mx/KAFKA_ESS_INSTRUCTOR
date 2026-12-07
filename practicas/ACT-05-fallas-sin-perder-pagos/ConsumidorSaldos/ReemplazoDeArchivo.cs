using System.Diagnostics;

namespace ConsumidorSaldos;

/// <summary>El archivo no se pudo guardar. El mensaje se muestra tal cual en la terminal.</summary>
public sealed class GuardadoFallidoException(string mensaje, Exception causa) : Exception(mensaje, causa);

/// <summary>
/// Reemplaza un archivo por otro. Windows no deja reemplazar un archivo que otro programa tiene
/// abierto, aunque solo lo esté leyendo. En macOS y Linux eso no falla.
/// </summary>
public static class ReemplazoDeArchivo
{
    public static readonly TimeSpan Plazo = TimeSpan.FromSeconds(2);

    private static readonly TimeSpan Espera = TimeSpan.FromMilliseconds(20);

    // Códigos de Windows, ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION y ERROR_ACCESS_DENIED.
    private const int EnUso = unchecked((int)0x80070020);
    private const int Bloqueado = unchecked((int)0x80070021);
    private const int AccesoDenegado = unchecked((int)0x80070005);

    public static void Reemplazar(string temporal, string destino) =>
        Reemplazar(destino, () => File.Move(temporal, destino, overwrite: true), ex => LoTieneAbiertoOtro(ex, destino));

    /// <summary>Reintenta solo mientras otro programa tiene abierto el archivo, y como máximo durante el plazo.</summary>
    public static void Reemplazar(string destino, Action mover, Func<Exception, bool> loTieneAbiertoOtro)
    {
        var reloj = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                mover();
                return;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                if (!loTieneAbiertoOtro(ex))
                {
                    throw new GuardadoFallidoException($"No se pudo guardar {Path.GetFileName(destino)}. {ex.Message}", ex);
                }

                if (reloj.Elapsed >= Plazo)
                {
                    throw new GuardadoFallidoException($"No se pudo guardar {Path.GetFileName(destino)} porque otro programa lo tiene abierto.", ex);
                }
            }

            Thread.Sleep(Espera);
        }
    }

    public static bool LoTieneAbiertoOtro(Exception ex, string destino) =>
        OperatingSystem.IsWindows() && ex.HResult switch
        {
            EnUso or Bloqueado => true,
            AccesoDenegado => SePuedeEscribir(destino),
            _ => false,
        };

    /// <summary>
    /// Windows responde acceso denegado tanto si otro programa tiene abierto el archivo como si
    /// falta permiso, es de solo lectura o es una carpeta. En estos tres casos no se puede escribir.
    /// </summary>
    private static bool SePuedeEscribir(string ruta)
    {
        try
        {
            using var archivo = new FileStream(ruta, FileMode.Open, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete);
            return true;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
        catch (IOException)
        {
            // Otro programa lo abrió sin compartirlo, o acaba de cambiar.
            return true;
        }
    }
}
