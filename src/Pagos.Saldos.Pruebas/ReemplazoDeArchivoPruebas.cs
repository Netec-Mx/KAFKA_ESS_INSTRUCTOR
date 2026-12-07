using System.Diagnostics;
using ConsumidorSaldos;
using Xunit;

namespace Pagos.Saldos.Pruebas;

public sealed class ReemplazoDeArchivoPruebas
{
    [Fact]
    public void ConElArchivoAbiertoTresVeces_LoLograALaCuarta()
    {
        var intentos = 0;

        ReemplazoDeArchivo.Reemplazar("mi-saldos.json", () =>
        {
            if (++intentos < 4)
            {
                throw new UnauthorizedAccessException();
            }
        }, _ => true);

        Assert.Equal(4, intentos);
    }

    [Fact]
    public void ConElArchivoSiempreAbierto_SeRindeALosDosSegundos()
    {
        var intentos = 0;
        var reloj = Stopwatch.StartNew();

        var error = Assert.Throws<GuardadoFallidoException>(() => ReemplazoDeArchivo.Reemplazar("carpeta/mi-saldos.json", () =>
        {
            intentos++;
            throw new UnauthorizedAccessException();
        }, _ => true));

        Assert.InRange(reloj.ElapsedMilliseconds, 2000, 2500);
        Assert.True(intentos > 10, $"Intentos {intentos}");
        Assert.Equal("No se pudo guardar mi-saldos.json porque otro programa lo tiene abierto.", error.Message);
    }

    [Fact]
    public void ConOtroErrorDeDisco_NoReintenta()
    {
        var intentos = 0;

        var error = Assert.Throws<GuardadoFallidoException>(() => ReemplazoDeArchivo.Reemplazar("mi-saldos.json", () =>
        {
            intentos++;
            throw new IOException("Disco lleno.");
        }, _ => false));

        Assert.Equal(1, intentos);
        Assert.Equal("No se pudo guardar mi-saldos.json. Disco lleno.", error.Message);
    }

    [Fact]
    public void SiElErrorCambia_DejaDeReintentar()
    {
        var intentos = 0;

        var error = Assert.Throws<GuardadoFallidoException>(() => ReemplazoDeArchivo.Reemplazar(
            "mi-saldos.json",
            () => throw (++intentos < 3 ? new UnauthorizedAccessException() : new IOException("Disco lleno.")),
            ex => ex is UnauthorizedAccessException));

        Assert.Equal(3, intentos);
        Assert.Equal("No se pudo guardar mi-saldos.json. Disco lleno.", error.Message);
    }

    [Theory]
    [InlineData(0x70020, true)]
    [InlineData(0x70021, true)]
    [InlineData(0x70070, false)]
    [InlineData(0x70003, false)]
    public void SoloEnWindowsYConEsosCodigos_EsOtroPrograma(int codigo, bool esperado)
    {
        var ex = new IOException("x", unchecked((int)0x80000000) | codigo);

        Assert.Equal(esperado && OperatingSystem.IsWindows(), ReemplazoDeArchivo.LoTieneAbiertoOtro(ex, "mi-saldos.json"));
    }
}
