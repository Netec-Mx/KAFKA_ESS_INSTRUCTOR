namespace Pagos.Contrato;

/// <summary>Pago registrado por la entidad financiera. Es el valor de cada evento.</summary>
public sealed record Pago(Guid Id, string Cuenta, decimal Monto, string Moneda, DateTimeOffset Fecha);
