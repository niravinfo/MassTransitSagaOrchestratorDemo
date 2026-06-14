namespace Shared.Messages;

public record ReserveInventory(Guid OrderId, string ProductId, int Quantity);
public record ReleaseInventory(Guid OrderId, string ProductId, int Quantity);
public record ProcessPayment(Guid OrderId, decimal Amount);
public record CancelOrder(Guid OrderId, string Reason);
public record CreateShipment(Guid OrderId, string Address);
public record SendNotification(Guid OrderId, string Message, bool IsFailure);
