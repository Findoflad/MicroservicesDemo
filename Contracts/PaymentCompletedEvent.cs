namespace Contracts;

public record PaymentCompletedEvent(Guid OrderId, decimal Amount);