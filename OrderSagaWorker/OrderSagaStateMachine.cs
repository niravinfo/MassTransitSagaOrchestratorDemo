namespace OrderSagaWorker;

using MassTransit;
using Shared.Messages;

public class OrderSagaStateMachine : MassTransitStateMachine<OrderSagaState>
{
    private readonly ILogger<OrderSagaStateMachine> _logger;

    public State Submitted { get; private set; } = null!;
    public State InventoryReservedState { get; private set; } = null!;
    public State PaymentProcessedState { get; private set; } = null!;
    public State Completed { get; private set; } = null!;
    public State Cancelled { get; private set; } = null!;

    public Event<OrderSubmitted> OrderSubmittedEvent { get; private set; } = null!;
    public Event<InventoryReserved> InventoryReservedEvent { get; private set; } = null!;
    public Event<InventoryOutOfStock> InventoryOutOfStockEvent { get; private set; } = null!;
    public Event<PaymentProcessed> PaymentProcessedEvent { get; private set; } = null!;
    public Event<PaymentFailed> PaymentFailedEvent { get; private set; } = null!;
    public Event<ShipmentCreated> ShipmentCreatedEvent { get; private set; } = null!;
    public Event<ShipmentFailed> ShipmentFailedEvent { get; private set; } = null!;

    public OrderSagaStateMachine(ILogger<OrderSagaStateMachine> logger)
    {
        _logger = logger;

        InstanceState(x => x.CurrentState);

        Event(() => OrderSubmittedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => InventoryReservedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => InventoryOutOfStockEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => PaymentProcessedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => PaymentFailedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => ShipmentCreatedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => ShipmentFailedEvent, x => x.CorrelateById(m => m.Message.OrderId));

        Initially(
            When(OrderSubmittedEvent)
                .Then(context =>
                {
                    context.Saga.ProductId = context.Message.ProductId;
                    context.Saga.Quantity = context.Message.Quantity;
                    context.Saga.Amount = context.Message.Amount;
                    context.Saga.Address = context.Message.Address;
                    context.Saga.OrderStatus = "Submitted";
                    context.Saga.CreatedAt = DateTime.UtcNow;
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogInformation("[Saga] Order {OrderId} submitted. Product: {ProductId}, Qty: {Qty}, Amount: {Amount:C}. Publishing ReserveInventory.",
                        context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity, context.Saga.Amount);
                })
                .Publish(context => new ReserveInventory(context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity))
                .TransitionTo(Submitted)
        );

        During(Submitted,
            When(InventoryReservedEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Processing";
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogInformation("[Saga] Inventory reserved for Order {OrderId}. Transitioning to {State}. Publishing ProcessPayment.",
                        context.Saga.CorrelationId, nameof(InventoryReservedState));
                })
                .Publish(context => new ProcessPayment(context.Saga.CorrelationId, context.Saga.Amount))
                .TransitionTo(InventoryReservedState),
            When(InventoryOutOfStockEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Cancelled";
                    context.Saga.FailureReason = context.Message.Reason;
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogWarning("[Saga] Inventory out of stock for Order {OrderId}. Reason: {Reason}. Compensating.",
                        context.Saga.CorrelationId, context.Message.Reason);
                })
                .Publish(context => new CancelOrder(context.Saga.CorrelationId, context.Message.Reason))
                .Publish(context => new SendNotification(context.Saga.CorrelationId, $"Order Cancelled: {context.Message.Reason}", true))
                .TransitionTo(Cancelled)
                .Finalize()
        );

        During(InventoryReservedState,
            When(PaymentProcessedEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Processing";
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogInformation("[Saga] Payment processed for Order {OrderId}. Transitioning to {State}. Publishing CreateShipment.",
                        context.Saga.CorrelationId, nameof(PaymentProcessedState));
                })
                .Publish(context => new CreateShipment(context.Saga.CorrelationId, context.Saga.Address))
                .TransitionTo(PaymentProcessedState),
            When(PaymentFailedEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Cancelled";
                    context.Saga.FailureReason = context.Message.Reason;
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogWarning("[Saga] Payment failed for Order {OrderId}. Reason: {Reason}. Compensating: releasing inventory.",
                        context.Saga.CorrelationId, context.Message.Reason);
                })
                .Publish(context => new ReleaseInventory(context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity))
                .Publish(context => new CancelOrder(context.Saga.CorrelationId, context.Message.Reason))
                .Publish(context => new SendNotification(context.Saga.CorrelationId, $"Payment Failed: {context.Message.Reason}. Order Cancelled.", true))
                .TransitionTo(Cancelled)
                .Finalize()
        );

        During(PaymentProcessedState,
            When(ShipmentCreatedEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Completed";
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogInformation("[Saga] Shipment created for Order {OrderId}. Transitioning to {State}. Publishing SendNotification.",
                        context.Saga.CorrelationId, nameof(Completed));
                })
                .Publish(context => new SendNotification(context.Saga.CorrelationId, "Your order has been shipped!", false))
                .TransitionTo(Completed),
            When(ShipmentFailedEvent)
                .Then(context =>
                {
                    context.Saga.OrderStatus = "Cancelled";
                    context.Saga.FailureReason = context.Message.Reason;
                    context.Saga.UpdatedAt = DateTime.UtcNow;
                    _logger.LogWarning("[Saga] Shipment failed for Order {OrderId}. Reason: {Reason}. Compensating: releasing inventory.",
                        context.Saga.CorrelationId, context.Message.Reason);
                })
                .Publish(context => new ReleaseInventory(context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity))
                .Publish(context => new CancelOrder(context.Saga.CorrelationId, context.Message.Reason))
                .Publish(context => new SendNotification(context.Saga.CorrelationId, $"Shipment Failed: {context.Message.Reason}. Order Cancelled.", true))
                .TransitionTo(Cancelled)
                .Finalize()
        );

        // Note: We commented out SetCompletedWhenFinalized to allow the saga to remain in the Cancelled state for auditing and troubleshooting purposes.
        //SetCompletedWhenFinalized();
    }
}
