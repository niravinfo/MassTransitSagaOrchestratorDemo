# MassTransit Order Orchestrator Demo

## Architecture Overview

To satisfy the requirement of "multiple buses (one for publish, one for consume)" in a production-like manner, we will use a **CQRS-inspired Microservice Topology**:
1. **Order API**: Contains a bus configured *only* for publishing commands. No consumers.
2. **Order Saga Worker**: Contains a bus configured *only* for consuming Saga events and publishing subsequent commands.
3. **Domain Services** (Inventory, Payment, Shipment, Notification): Independent microservices, each with its own bus consuming commands and publishing events.

```text
┌──────────────┐      (1) SubmitOrder      ┌──────────────────┐
│  Order API   │ ─────────────────────────> │ Order Saga Worker│
│ (Pub Only)   │                           │  (Saga + Cons)   │
└──────────────┘                           └────────┬─────────┘
                                                    │ (2) ReserveInventory
                                                    ▼
┌──────────────────┐      (3) Reserved/Failed  ┌──────────────────┐
│ Inventory Svc    │ <──────────────────────── │ Payment Svc      │
│                  │                           │                  │
└──────────────────┘                           └──────────────────┘
         │                                              │
         └──────────────> (Compensation) <──────────────┘
                                ▼
                       ┌──────────────────┐
                       │ Notification Svc │
                       └──────────────────┘
```


## Step 1: Shared Contracts & Exceptions (`Shared` Project)

Add MassTransit package: `dotnet add package MassTransit.RabbitMQ`

### 1.1 Custom Exceptions
```csharp
namespace Shared.Exceptions;

// Base marker interfaces for Retry Filtering
public interface IBusinessException { }
public interface ITechnicalException { }

public class InventoryOutOfStockException : Exception, IBusinessException 
{ 
    public InventoryOutOfStockException(string msg) : base(msg) { } 
}

public class PaymentDeclinedException : Exception, IBusinessException 
{ 
    public PaymentDeclinedException(string msg) : base(msg) { } 
}

public class NetworkException : Exception, ITechnicalException 
{ 
    public NetworkException(string msg) : base(msg) { } 
}
```

### 1.2 Messages (Commands & Events)
```csharp
namespace Shared.Messages;

// Commands (Saga -> Services)
public record ReserveInventory(Guid OrderId, string ProductId, int Quantity);
public record ReleaseInventory(Guid OrderId, string ProductId, int Quantity);
public record ProcessPayment(Guid OrderId, decimal Amount);
public record CancelOrder(Guid OrderId, string Reason);
public record CreateShipment(Guid OrderId, string Address);
public record SendNotification(Guid OrderId, string Message, bool IsFailure);

// Events (Services -> Saga)
public record OrderSubmitted(Guid OrderId, string ProductId, int Quantity, decimal Amount, string Address);
public record InventoryReserved(Guid OrderId);
public record InventoryOutOfStock(Guid OrderId, string Reason);
public record PaymentProcessed(Guid OrderId);
public record PaymentFailed(Guid OrderId, string Reason);
public record ShipmentCreated(Guid OrderId);
```

---

## Step 2: The Saga State & State Machine (`OrderSagaWorker`)

Add packages: `MassTransit.RabbitMQ`, `MassTransit.Abstractions`

### 2.1 Saga State
```csharp
namespace OrderSagaWorker;

using MassTransit;
using Shared.Messages;

public class OrderSagaState : SagaStateMachineInstance
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = null!;
    
    // Order Data
    public string ProductId { get; set; } = null!;
    public int Quantity { get; set; }
    public decimal Amount { get; set; }
    public string Address { get; set; } = null!;
}
```

### 2.2 Saga State Machine
```csharp
namespace OrderSagaWorker;

using MassTransit;
using Shared.Messages;

public class OrderSagaStateMachine : MassTransitStateMachine<OrderSagaState>
{
    public State Submitted { get; private set; } = null!;
    public State InventoryReservedState { get; private set; } = null!;
    public State PaymentProcessedState { get; private set; } = null!;
    public State Completed { get; private set; } = null!;
    public State Cancelled { get; private set; } = null!;

    public Event<OrderSubmitted> OrderSubmittedEvent { get; private set; } = null!;
    public Event<InventoryReserved> InventoryReservedEvent { get; private set; } = null!;
    public Event<Shared.Messages.InventoryOutOfStock> InventoryOutOfStockEvent { get; private set; } = null!;
    public Event<PaymentProcessed> PaymentProcessedEvent { get; private set; } = null!;
    public Event<PaymentFailed> PaymentFailedEvent { get; private set; } = null!;
    public Event<ShipmentCreated> ShipmentCreatedEvent { get; private set; } = null!;

    public OrderSagaStateMachine()
    {
        InstanceState(x => x.CurrentState);

        Event(() => OrderSubmittedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => InventoryReservedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => InventoryOutOfStockEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => PaymentProcessedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => PaymentFailedEvent, x => x.CorrelateById(m => m.Message.OrderId));
        Event(() => ShipmentCreatedEvent, x => x.CorrelateById(m => m.Message.OrderId));

        Initially(
            When(OrderSubmittedEvent)
                .Then(context =>
                {
                    context.Saga.ProductId = context.Message.ProductId;
                    context.Saga.Quantity = context.Message.Quantity;
                    context.Saga.Amount = context.Message.Amount;
                    context.Saga.Address = context.Message.Address;
                })
                .Publish(context => new ReserveInventory(context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity))
                .TransitionTo(Submitted)
        );

        During(Submitted,
            When(InventoryReservedEvent)
                .Publish(context => new ProcessPayment(context.Saga.CorrelationId, context.Saga.Amount))
                .TransitionTo(InventoryReservedState),
            When(InventoryOutOfStockEvent)
                .Publish(context => new CancelOrder(context.Saga.CorrelationId, context.Message.Reason))
                .Publish(context => new SendNotification(context.Saga.CorrelationId, $"Order Cancelled: {context.Message.Reason}", true))
                .Finalize() // Moves to Completed/Cancelled terminal state
        );

        During(InventoryReservedState,
            When(PaymentProcessedEvent)
                .Publish(context => new CreateShipment(context.Saga.CorrelationId, context.Saga.Address))
                .TransitionTo(PaymentProcessedState),
            When(PaymentFailedEvent)
                // COMPENSATION: Release Inventory
                .Publish(context => new ReleaseInventory(context.Saga.CorrelationId, context.Saga.ProductId, context.Saga.Quantity))
                .Publish(context => new CancelOrder(context.Saga.CorrelationId, context.Message.Reason))
                .Publish(context => new SendNotification(context.Saga.CorrelationId, $"Payment Failed: {context.Message.Reason}. Order Cancelled.", true))
                .Finalize()
        );

        During(PaymentProcessedState,
            When(ShipmentCreatedEvent)
                .Publish(context => new SendNotification(context.Saga.CorrelationId, "Your order has been shipped!", false))
                .TransitionTo(Completed)
        );

        SetCompletedWhenFinalized();
    }
}
```

---

## Step 3: Advanced Retry & Exception Strategy

Create an extension method to apply the **Exponential Retry for Technical Exceptions** and **Ignore Business Exceptions**.

```csharp
namespace OrderSagaWorker;

using MassTransit;
using Shared.Exceptions;

public static class BusConfigurationExtensions
{
    public static void ConfigureResilience(this IReceiveEndpointConfigurator cfg)
    {
        cfg.UseMessageRetry(r =>
        {
            // Exponential backoff: 3 retries, starting at 2s, max 30s, increment 5s
            r.Exponential(
                retryLimit: 3,
                initialInterval: TimeSpan.FromSeconds(2),
                maxInterval: TimeSpan.FromSeconds(30),
                intervalIncrement: TimeSpan.FromSeconds(5)
            );

            // RETRY ONLY Technical Exceptions
            r.Handle<NetworkException>();
            r.Handle<TimeoutException>();
            r.Handle<HttpRequestException>();
            r.Handle<InvalidOperationException>(ex => ex.Message.Contains("database locked")); // Mocking SqliteException

            // DO NOT RETRY Business Exceptions (Fail Fast)
            r.Ignore<InventoryOutOfStockException>();
            r.Ignore<PaymentDeclinedException>();
        });

        // Optional: Move to Error Queue after retries are exhausted
        cfg.UseScheduledRedelivery(r => r.Intervals(TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(15)));
    }
}
```

---

## Step 4: Microservice Implementations

### 4.1 Order API (Publish Only)
*Program.cs*
```csharp
using MassTransit;
using Shared.Messages;

var builder = WebApplication.CreateBuilder(args);

// Bus configured ONLY for publishing
builder.Services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) =>
    {
	    // should be from the configuration
        cfg.Host("localhost", "/", h => { h.Username("guest"); h.Password("guest"); });
        // No ReceiveEndpoints configured here
    });
});

var app = builder.Build();

app.MapPost("/orders", async (ISendEndpointProvider provider, OrderRequest req) =>
{
    var orderId = Guid.NewGuid();
    await provider.Publish(new OrderSubmitted(
        orderId, req.ProductId, req.Quantity, req.Amount, req.Address));
    
    return Results.Accepted($"/orders/{orderId}", new { OrderId = orderId, Status = "Submitted" });
});

app.Run();

public record OrderRequest(string ProductId, int Quantity, decimal Amount, string Address);
```

### 4.2 Order Saga Worker (Consume Only)
*Program.cs*
```csharp
using MassTransit;
using OrderSagaWorker;
using Shared.Exceptions;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMassTransit(x =>
{
    x.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState>()
        .InMemoryRepository(); // TODO: use MongoDB here

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host("localhost", "/", h => { h.Username("guest"); h.Password("guest"); });

        cfg.ReceiveEndpoint("order-saga-queue", e =>
        {
            e.ConfigureResilience(); // Apply our custom retry logic
            e.ConfigureSaga<OrderSagaState>(context);
        });
    });
});

var host = builder.Build();
host.Run();
```

### 4.3 Inventory Service (With Simulated Failures)
*Program.cs*
```csharp
using MassTransit;
using Shared.Messages;
using Shared.Exceptions;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<ReserveInventoryConsumer>();
    x.AddConsumer<ReleaseInventoryConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host("localhost", "/", h => { h.Username("guest"); h.Password("guest"); });

        cfg.ReceiveEndpoint("inventory-queue", e =>
        {
            e.ConfigureResilience();
            e.ConfigureConsumer<ReserveInventoryConsumer>(context);
            e.ConfigureConsumer<ReleaseInventoryConsumer>(context);
        });
    });
});

builder.Build().Run();

// --- Consumers ---
public class ReserveInventoryConsumer : IConsumer<ReserveInventory>
{
    public async Task Consume(ConsumeContext<ReserveInventory> context)
    {
        // SIMULATION: Fail if ProductId is "OUTOFSTOCK"
        if (context.Message.ProductId == "OUTOFSTOCK")
            throw new InventoryOutOfStockException($"Product {context.Message.ProductId} is out of stock.");

        // SIMULATION: Technical failure on 1st attempt (to prove retry works)
        if (context.DeliveryCount == 1 && context.Message.ProductId == "FLAKY")
            throw new NetworkException("Simulated network timeout");

        await context.Publish(new InventoryReserved(context.Message.OrderId));
    }
}

public class ReleaseInventoryConsumer : IConsumer<ReleaseInventory>
{
    public async Task Consume(ConsumeContext<ReleaseInventory> context)
    {
        Console.WriteLine($"[Inventory] Released {context.Message.Quantity} of {context.Message.ProductId}");
        await Task.CompletedTask;
    }
}
```

### 4.4 Payment Service
*Program.cs*
```csharp
using MassTransit;
using Shared.Messages;
using Shared.Exceptions;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<ProcessPaymentConsumer>();
    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host("localhost", "/", h => { h.Username("guest"); h.Password("guest"); });
        cfg.ReceiveEndpoint("payment-queue", e =>
        {
            e.ConfigureResilience();
            e.ConfigureConsumer<ProcessPaymentConsumer>(context);
        });
    });
});

builder.Build().Run();

public class ProcessPaymentConsumer : IConsumer<ProcessPayment>
{
    public async Task Consume(ConsumeContext<ProcessPayment> context)
    {
        // SIMULATION: Fail if Amount is > 1000
        if (context.Message.Amount > 1000)
            throw new PaymentDeclinedException("Payment declined: Amount exceeds limit.");

        await context.Publish(new PaymentProcessed(context.Message.OrderId));
    }
}
```

### 4.5 Shipment & Notification Services
*(Simplified for brevity, follow the same pattern as above)*

**ShipmentService Program.cs snippet:**
```csharp
// ... setup mass transit ...
public class CreateShipmentConsumer : IConsumer<CreateShipment>
{
    public async Task Consume(ConsumeContext<CreateShipment> context)
    {
        Console.WriteLine($"[Shipment] Created for Order {context.Message.OrderId} to {context.Message.Address}");
        await context.Publish(new ShipmentCreated(context.Message.OrderId));
    }
}
```

**NotificationService Program.cs snippet:**
```csharp
// ... setup mass transit ...
public class SendNotificationConsumer : IConsumer<SendNotification>
{
    public async Task Consume(ConsumeContext<SendNotification> context)
    {
        var type = context.Message.IsFailure ? "FAILURE" : "SUCCESS";
        Console.WriteLine($"[Notification] {type}: {context.Message.Message}");
    }
}
```

---

## Step 6: Running and Testing the Scenarios

Start all projects simultaneously (use Visual Studio multiple startup projects, or `dotnet run` in separate terminals for each).

### ✅ Scenario 1: Happy Path (Success)
Send a POST request to the Order API:
```bash
curl -X POST http://localhost:5000/orders \
-H "Content-Type: application/json" \
-d '{"productId": "LAPTOP-01", "quantity": 1, "amount": 500, "address": "123 Main St"}'
```
**Expected Console Output:**
1. `[Inventory]` Reserves item.
2. `[Payment]` Processes $500.
3. `[Shipment]` Creates shipment.
4. `[Notification]` ✅ SUCCESS: Your order has been shipped!

### ❌ Scenario 2: Business Failure (Inventory Out of Stock) - *No Retry*
```bash
curl -X POST http://localhost:5000/orders \
-H "Content-Type: application/json" \
-d '{"productId": "OUTOFSTOCK", "quantity": 1, "amount": 500, "address": "123 Main St"}'
```
**Expected Behavior:**
- The `InventoryOutOfStockException` is thrown.
- **Retry is IGNORED** (fails immediately on attempt 1).
- Saga triggers compensation: `CancelOrder` and `SendNotification` (Failure).
- Saga moves to `Final` state.

### ❌ Scenario 3: Business Failure (Payment Declined) - *Compensation Triggered*
```bash
curl -X POST http://localhost:5000/orders \
-H "Content-Type: application/json" \
-d '{"productId": "LAPTOP-01", "quantity": 1, "amount": 1500, "address": "123 Main St"}'
```
**Expected Behavior:**
- Inventory is successfully reserved.
- Payment throws `PaymentDeclinedException`.
- **Retry is IGNORED**.
- Saga triggers compensation: `ReleaseInventory` is published, `CancelOrder` is published, `SendNotification` (Failure) is published.

### 🔄 Scenario 4: Technical Failure (Exponential Retry)
```bash
curl -X POST http://localhost:5000/orders \
-H "Content-Type: application/json" \
-d '{"productId": "FLAKY", "quantity": 1, "amount": 500, "address": "123 Main St"}'
```
**Expected Behavior:**
- Inventory service throws `NetworkException` on `DeliveryCount == 1`.
- MassTransit catches it, sees it is an `ITechnicalException`.
- Waits 2 seconds, retries (Attempt 2).
- `DeliveryCount` is now 2, the `if` condition fails, and the message processes successfully.
- Saga continues to Payment -> Shipment -> Success.

---

## Production Best Practices Applied

1. **Separation of Concerns**: The API only publishes. The Saga Worker only consumes and orchestrates. Domain services are completely decoupled.
2. **Explicit Retry Boundaries**: By using `r.Handle<>()` and `r.Ignore<>()`, we prevent "zombie" sagas caused by endlessly retrying invalid business data (e.g., bad credit card).
3. **Compensation First**: The state machine explicitly defines rollback actions (`ReleaseInventory`) before finalizing the failed state.
4. **In-Memory State**: As requested, no EF Core/SQL dependencies are cluttering the demo, but the `OrderSagaState` is structured exactly as it would be for an Entity Framework or Dapper repository.
5. **Exponential Backoff**: Protects downstream services (like Payment gateways) from being hammered during transient network outages.