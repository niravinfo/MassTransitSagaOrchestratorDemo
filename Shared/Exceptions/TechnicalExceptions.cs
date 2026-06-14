namespace Shared.Exceptions;

public interface ITechnicalException { }

public class NetworkException : Exception, ITechnicalException
{
    public NetworkException(string msg) : base(msg) { }
}
