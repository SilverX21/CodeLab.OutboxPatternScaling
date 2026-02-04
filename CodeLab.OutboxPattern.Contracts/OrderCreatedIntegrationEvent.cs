namespace CodeLab.OutboxPattern.Contracts;

public sealed record OrderCreatedIntegrationEvent(Guid OrderId);