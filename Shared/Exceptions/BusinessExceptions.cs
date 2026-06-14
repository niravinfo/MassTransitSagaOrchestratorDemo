namespace Shared.Exceptions;

public interface IBusinessException { }

public class InventoryOutOfStockException : Exception, IBusinessException
{
    public InventoryOutOfStockException(string msg) : base(msg) { }
}

public class PaymentDeclinedException : Exception, IBusinessException
{
    public PaymentDeclinedException(string msg) : base(msg) { }
}
