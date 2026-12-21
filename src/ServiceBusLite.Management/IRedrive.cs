namespace ServiceBusLite.Management;

public interface IRedrive
{
    Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken);
}

/// <summary>Move one available message. Confirmation must match Source.Entity.Name exactly.
/// For subscription replay, preview and send the replacement to its parent topic.</summary>
public sealed record RedriveRequest(MessageKey Source, SendRequest Replacement, string Confirmation);
