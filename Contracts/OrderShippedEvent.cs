namespace Contracts;

public record OrderShippedEvent(Guid OrderId, string TrackingNumber);