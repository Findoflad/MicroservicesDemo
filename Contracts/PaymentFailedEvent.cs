namespace Contracts;

public record PaymentFailedEvent(Guid OrderId, decimal Amount, string Reason);