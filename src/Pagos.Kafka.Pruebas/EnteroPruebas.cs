using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pagos.Kafka.Pruebas;

public class EnteroPruebas
{
    private const string Clave = "Aplicacion:DemoraMs";

    private static IConfiguration Con(string? valor) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection([new KeyValuePair<string, string?>(Clave, valor)])
            .Build();

    [Theory]
    [InlineData("0", 0)]
    [InlineData("200", 200)]
    public void ValorValido_SeUsa(string valor, int esperado)
    {
        Assert.Equal(esperado, ConfiguracionKafka.Entero(Con(valor), Clave, porDefecto: 7));
    }

    [Theory]
    [InlineData("")]
    [InlineData(null)]
    public void SinValor_UsaElPorDefecto(string? valor)
    {
        Assert.Equal(7, ConfiguracionKafka.Entero(Con(valor), Clave, porDefecto: 7));
    }

    [Theory]
    [InlineData("-1")]
    [InlineData("1.5")]
    [InlineData("1,5")]
    [InlineData("50ms")]
    [InlineData("99999999999")]
    public void ValorInvalido_NombraLaClave(string valor)
    {
        var ex = Assert.Throws<ConfiguracionInvalidaException>(() => ConfiguracionKafka.Entero(Con(valor), Clave, porDefecto: 7));
        Assert.Equal($"{Clave} debe ser un entero mayor o igual que 0.", ex.Message);
    }

    [Fact]
    public void SinValorNiPorDefecto_EsObligatoria()
    {
        Assert.Throws<ConfiguracionInvalidaException>(() => ConfiguracionKafka.Entero(Con(""), Clave));
    }
}
