using Xunit;

namespace Pagos.Kafka.Pruebas;

public class SalidaPruebas
{
    [Theory]
    [InlineData("c1", "c1 [OK] texto")]
    [InlineData(" c1 ", "c1 [OK] texto")]
    [InlineData("", "[OK] texto")]
    [InlineData("  ", "[OK] texto")]
    [InlineData(null, "[OK] texto")]
    public void ElNombreVaAlInicioDeLaLinea(string? nombre, string esperada)
    {
        Assert.Equal(esperada, new Salida(nombre).Linea("[OK] texto"));
    }

    [Theory]
    [InlineData(new int[0], "ninguna")]
    [InlineData(new[] { 2 }, "2")]
    [InlineData(new[] { 10, 2, 0 }, "0, 2, 10")]
    public void LasParticionesSalenDeMenorAMayor(int[] particiones, string esperada)
    {
        Assert.Equal(esperada, Salida.Particiones(particiones));
    }
}
