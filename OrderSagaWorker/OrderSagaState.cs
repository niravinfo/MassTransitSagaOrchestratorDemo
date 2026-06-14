namespace OrderSagaWorker;

using MassTransit;

public class OrderSagaState : SagaStateMachineInstance, ISagaVersion
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = null!;
    public int Version { get; set; }

    public string ProductId { get; set; } = null!;
    public int Quantity { get; set; }
    public decimal Amount { get; set; }
    public string Address { get; set; } = null!;
    public string OrderStatus { get; set; } = null!;
    public string? FailureReason { get; set; }

    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}
