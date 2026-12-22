namespace ServiceBusLite.IsolatedReset;

public enum IsolatedResetError
{
    ResetNotEnabled,
    FixtureBusy,
    ResetInProgress,
    StaleGeneration,
    OwnershipProofFailed,
    SharedTarget,
    ResetFailed,
    FixtureFaulted,
    InvalidOperation
}

public sealed class IsolatedResetException : InvalidOperationException
{
    public IsolatedResetException(IsolatedResetError code, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        Code = code;
    }

    public IsolatedResetError Code { get; }
}
