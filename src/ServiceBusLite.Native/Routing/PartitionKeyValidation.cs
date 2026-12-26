using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;

namespace ServiceBusLite.Native.Routing;

/// <summary>
/// Validates message partition metadata accepted for compatibility. Partitioned
/// entities are not simulated, but PartitionKey still follows Service Bus length
/// and session-consistency rules at send time.
/// </summary>
internal static class PartitionKeyValidation
{
    internal const int MaxLength = 128;

    internal static Error? Error(string? partitionKey, string? sessionId, bool requireSessionMatch)
    {
        if (partitionKey is null)
        {
            return null;
        }

        if (partitionKey.Length > MaxLength)
        {
            return new Error
            {
                Condition = AmqpErrorCode.InvalidField,
                Description = "PartitionKey cannot exceed 128 characters.",
            };
        }

        if (requireSessionMatch && sessionId is not null &&
            !string.Equals(partitionKey, sessionId, StringComparison.Ordinal))
        {
            return new Error
            {
                Condition = AmqpErrorCode.InvalidField,
                Description = "PartitionKey must match SessionId when both are set.",
            };
        }

        return null;
    }

    internal static AmqpException? Exception(string? partitionKey, string? sessionId, bool requireSessionMatch) =>
        Error(partitionKey, sessionId, requireSessionMatch) is { } error ? new AmqpException(error) : null;
}
