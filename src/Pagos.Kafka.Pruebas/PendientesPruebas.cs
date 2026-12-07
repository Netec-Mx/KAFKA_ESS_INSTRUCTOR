using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pagos.Kafka.Pruebas;

public class PendientesPruebas
{
    private static IReadOnlyList<string> Pendientes(params (string Clave, string? Valor)[] valores) =>
        ConfiguracionKafka.Pendientes(new ConfigurationBuilder()
            .AddInMemoryCollection(valores.Select(v => new KeyValuePair<string, string?>(v.Clave, v.Valor)))
            .Build());

    [Fact]
    public void ConfiguracionCompleta_NoTienePendientes()
    {
        Assert.Empty(Pendientes(
            ("Kafka:bootstrap.servers", "127.0.0.1:32100"),
            ("Kafka:partitioner", "murmur2_random"),
            ("Aplicacion:Topic", "pagos")));
    }

    [Fact]
    public void ValoresCompletar_SeNombranTodos()
    {
        Assert.Equal(
            ["Aplicacion:Cuentas:1", "Kafka:bootstrap.servers", "Kafka:partitioner"],
            Pendientes(
                ("Kafka:bootstrap.servers", "COMPLETAR"),
                ("Kafka:enable.idempotence", "true"),
                ("Kafka:partitioner", "COMPLETAR"),
                ("Aplicacion:Cuentas:0", "CTA-1001"),
                ("Aplicacion:Cuentas:1", "COMPLETAR")));
    }

    [Theory]
    [InlineData("completar")]
    [InlineData(" COMPLETAR")]
    [InlineData("COMPLETAR ")]
    [InlineData("COMPLETARLO")]
    [InlineData("")]
    public void SoloCuentaElValorExacto(string valor)
    {
        Assert.Empty(Pendientes(
            ("Kafka:bootstrap.servers", "127.0.0.1:32100"),
            ("Kafka:partitioner", valor)));
    }

    [Fact]
    public void SinBootstrap_QuedaPendiente()
    {
        Assert.Equal(["Kafka:bootstrap.servers"], Pendientes(("Kafka:group.id", "un-grupo")));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public void BootstrapVacio_QuedaPendiente(string? valor)
    {
        Assert.Equal(["Kafka:bootstrap.servers"], Pendientes(("Kafka:bootstrap.servers", valor)));
    }

    [Fact]
    public void BootstrapCompletar_SeNombraUnaSolaVez()
    {
        Assert.Equal(["Kafka:bootstrap.servers"], Pendientes(("Kafka:bootstrap.servers", "COMPLETAR")));
    }
}
