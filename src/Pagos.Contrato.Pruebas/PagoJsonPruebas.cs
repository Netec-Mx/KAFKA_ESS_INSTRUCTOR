using System.Globalization;
using Pagos.Contrato;
using Xunit;

namespace Pagos.Contrato.Pruebas;

public class PagoJsonPruebas
{
    private const string Id = "6f1c2d3e-0000-4000-8000-000000000001";
    private const string Fecha = "2026-11-27T23:40:00+00:00";

    [Fact]
    public void PagoValido_IdaYVuelta_ConservaTodosLosValores()
    {
        var original = new Pago(Guid.Parse(Id), "CTA-1001", 12345.67m, "COP", DateTimeOffset.Parse(Fecha, CultureInfo.InvariantCulture));

        var json = PagoJson.Serializar(original);
        var pudo = PagoJson.Deserializar(json, out var leido);

        Assert.True(pudo);
        Assert.Equal(original, leido);
    }

    [Fact]
    public void Serializar_UsaCamelCase()
    {
        var pago = new Pago(Guid.Parse(Id), "CTA-1001", 10m, "COP", DateTimeOffset.Parse(Fecha, CultureInfo.InvariantCulture));

        var json = PagoJson.Serializar(pago);

        Assert.Equal(
            $$"""{"id":"{{Id}}","cuenta":"CTA-1001","monto":10,"moneda":"COP","fecha":"{{Fecha}}"}""",
            json);
    }

    [Theory]
    [InlineData("esto no es json")]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("{}")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":"CTA-1001","moneda":"COP","fecha":"{{Fecha}}"}""")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":null,"monto":10,"moneda":"COP","fecha":"{{Fecha}}"}""")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":"CTA-1001","monto":"diez","moneda":"COP","fecha":"{{Fecha}}"}""")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":"CTA-1001","monto":true,"moneda":"COP","fecha":"{{Fecha}}"}""")]
    public void TextoInvalido_DevuelveFalseSinLanzar(string json)
    {
        var pudo = true;
        Pago? pago = null;

        var excepcion = Record.Exception(() => pudo = PagoJson.Deserializar(json, out pago));

        Assert.Null(excepcion);
        Assert.False(pudo);
        Assert.Null(pago);
    }

    [Theory]
    [InlineData(null, "valor vacío")]
    [InlineData("   ", "valor vacío")]
    [InlineData("esto no es json", "no es JSON")]
    [InlineData("[1]", "no es un objeto JSON")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":"CTA-1001","moneda":"COP","fecha":"{{Fecha}}"}""", "falta monto")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":null,"monto":10,"moneda":"COP","fecha":"{{Fecha}}"}""", "cuenta en null")]
    [InlineData($$"""{"id":"{{Id}}","cuenta":"CTA-1001","monto":"diez","moneda":"COP","fecha":"{{Fecha}}"}""", "un campo tiene un tipo que no corresponde")]
    public void MotivoDeRechazo_DiceQueFalla(string? json, string esperado)
    {
        Assert.False(PagoJson.Deserializar(json, out _));
        Assert.Equal(esperado, PagoJson.MotivoDeRechazo(json));
    }

    [Fact]
    public void TextoNulo_DevuelveFalse()
    {
        Assert.False(PagoJson.Deserializar(null, out var pago));
        Assert.Null(pago);
    }
}
