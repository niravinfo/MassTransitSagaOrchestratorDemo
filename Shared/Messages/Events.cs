namespace Shared.Messages;

public record OrderSubmitted(Guid OrderId, string ProductId, int Quantity, decimal Amount, string Address);
public record InventoryReserved(Guid OrderId);
public record InventoryOutOfStock(Guid OrderId, string Reason);
public record PaymentProcessed(Guid OrderId);
public record PaymentFailed(Guid OrderId, string Reason);
public record ShipmentCreated(Guid OrderId);
public record ShipmentFailed(Guid OrderId, string Reason);
