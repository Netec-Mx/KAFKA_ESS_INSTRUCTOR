using System.Diagnostics;
using ConsumidorSaldos;
using Pagos.Contrato;
using Xunit;

namespace Pagos.Saldos.Pruebas;

public sealed class LibroDeSaldosPruebas : IDisposable
{
    private readonly string _carpeta = Directory.CreateTempSubdirectory("libro").FullName;

    private string Ruta => Path.Combine(_carpeta, "mi-saldos.json");

    public void Dispose() => Directory.Delete(_carpeta, recursive: true);

    private static Pago Pago(int numero, string cuenta, decimal monto) =>
        new(new Guid(numero, 0, 0, new byte[8]), cuenta, monto, "COP", DateTimeOffset.UnixEpoch);

    [Fact]
    public void Aplicar_SumaPorCuentaYDevuelveElSaldoNuevo()
    {
        var libro = LibroDeSaldos.Abrir(Ruta);

        Assert.Equal(10.50m, libro.Aplicar(Pago(1, "CTA-1001", 10.50m)));
        Assert.Equal(5m, libro.Aplicar(Pago(2, "CTA-1002", 5m)));
        Assert.Equal(12.50m, libro.Aplicar(Pago(3, "CTA-1001", 2m)));
    }

    [Fact]
    public void AlAbrirDeNuevo_ConservaSaldosEIds()
    {
        var primero = LibroDeSaldos.Abrir(Ruta);
        primero.Aplicar(Pago(1, "CTA-1001", 10.50m));
        primero.Aplicar(Pago(2, "CTA-1001", 1m));

        var segundo = LibroDeSaldos.Abrir(Ruta);

        Assert.Equal(2, segundo.CantidadAplicados);
        Assert.True(segundo.YaAplicado(Pago(1, "x", 0).Id));
        Assert.False(segundo.YaAplicado(Pago(3, "x", 0).Id));
        Assert.Equal(12.50m, segundo.Aplicar(Pago(3, "CTA-1001", 1m)));
    }

    [Fact]
    public void ElMismoPagoDosVeces_SeSumaDosVecesYQuedaDosVecesEnLaLista()
    {
        var libro = LibroDeSaldos.Abrir(Ruta);
        libro.Aplicar(Pago(1, "CTA-1001", 10m));

        Assert.Equal(20m, libro.Aplicar(Pago(1, "CTA-1001", 10m)));
        Assert.Equal(2, LibroDeSaldos.Abrir(Ruta).CantidadAplicados);
    }

    [Fact]
    public void Guardar_NoDejaArchivoTemporal()
    {
        LibroDeSaldos.Abrir(Ruta).Aplicar(Pago(1, "CTA-1001", 10m));

        Assert.Equal([Ruta], Directory.GetFiles(_carpeta));
    }

    [Fact]
    public async Task Guardar_ConElLibroAbiertoUnMomento_EsperaYGuardaTodo()
    {
        var libro = LibroDeSaldos.Abrir(Ruta);
        libro.Aplicar(Pago(1, "CTA-1001", 10m));
        var lector = Leer();
        var soltar = Task.Run(async () =>
        {
            await Task.Delay(500, TestContext.Current.CancellationToken);
            lector.Dispose();
        }, TestContext.Current.CancellationToken);

        libro.Aplicar(Pago(2, "CTA-1001", 5m));

        await soltar;
        Assert.Equal(2, LibroDeSaldos.Abrir(Ruta).CantidadAplicados);
        Assert.Equal([Ruta], Directory.GetFiles(_carpeta));
    }

    [Fact]
    public void Guardar_ConElLibroAbiertoSiempre_EnWindowsFallaYNoDanaElAnterior()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Solo Windows impide reemplazar un archivo abierto.");
        var libro = LibroDeSaldos.Abrir(Ruta);
        libro.Aplicar(Pago(1, "CTA-1001", 10m));
        using (Leer())
        {
            var error = Assert.Throws<GuardadoFallidoException>(() => libro.Aplicar(Pago(2, "CTA-1001", 5m)));
            Assert.Equal("No se pudo guardar mi-saldos.json porque otro programa lo tiene abierto.", error.Message);
        }

        Assert.Equal(1, LibroDeSaldos.Abrir(Ruta).CantidadAplicados);
    }

    [Fact]
    public void Guardar_ConElLibroDeSoloLectura_EnWindowsFallaDeInmediato()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "En macOS y Linux se puede reemplazar un archivo de solo lectura.");
        var libro = LibroDeSaldos.Abrir(Ruta);
        libro.Aplicar(Pago(1, "CTA-1001", 10m));
        File.SetAttributes(Ruta, FileAttributes.ReadOnly);
        try
        {
            FallaDeInmediato(() => libro.Aplicar(Pago(2, "CTA-1001", 5m)));
        }
        finally
        {
            File.SetAttributes(Ruta, FileAttributes.Normal);
        }
    }

    [Fact]
    public void Guardar_ConUnaCarpetaEnElLugarDelLibro_FallaDeInmediato()
    {
        Directory.CreateDirectory(Ruta);

        FallaDeInmediato(() => LibroDeSaldos.Abrir(Ruta).Aplicar(Pago(1, "CTA-1001", 10m)));
    }

    [Fact]
    public void Guardar_SinLaCarpetaDelLibro_FallaDeInmediato() =>
        FallaDeInmediato(() => LibroDeSaldos.Abrir(Path.Combine(_carpeta, "no-existe", "mi-saldos.json")).Aplicar(Pago(1, "CTA-1001", 10m)));

    /// <summary>Abre el libro para leer, con todo compartido, como lo hacen los programas de Git Bash.</summary>
    private FileStream Leer() => new(Ruta, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);

    private static void FallaDeInmediato(Action guardar)
    {
        var reloj = Stopwatch.StartNew();
        var error = Assert.Throws<GuardadoFallidoException>(guardar);

        Assert.True(reloj.Elapsed < TimeSpan.FromSeconds(1), $"Tardó {reloj.ElapsedMilliseconds} ms");
        Assert.StartsWith("No se pudo guardar mi-saldos.json. ", error.Message);
        Assert.DoesNotContain("otro programa", error.Message);
    }
}
