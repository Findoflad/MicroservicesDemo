namespace Contracts;

public record OrderCreatedEvent(Guid OrderId, string CustomerEmail, decimal Amount);