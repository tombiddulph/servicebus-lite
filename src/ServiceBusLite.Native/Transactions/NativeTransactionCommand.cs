using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native.Transactions;

internal enum NativeTransactionCommandKind
{
    Declare,
    Discharge,
}

internal readonly record struct NativeTransactionCommand(
    NativeTransactionCommandKind Kind,
    bool HasGlobalId,
    byte[]? TxnId,
    bool Fail);

internal static class NativeTransactionCommandCodec
{
    private const ulong DeclareCode = 49;
    private const ulong DischargeCode = 50;
    private const string DeclareName = "amqp:declare:list";
    private const string DischargeName = "amqp:discharge:list";

    internal static Error InvalidCommand() =>
        new() { Condition = AmqpErrorCode.InvalidField, Description = "The transaction command is invalid." };

    internal static Error MissingTransactionId() =>
        new() { Condition = AmqpErrorCode.InvalidField, Description = "The transaction identifier is required." };

    internal static Error GlobalIdsNotSupported() =>
        new() { Condition = AmqpErrorCode.NotImplemented, Description = "Global transaction identifiers are not supported." };

    internal static bool TryParse(
        AmqpMessage message,
        out NativeTransactionCommand command,
        out Error? error)
    {
        command = default;
        error = null;
        AmqpEnvelope envelope;
        try
        {
            message.Deserialize(SectionFlag.All);
            byte[] wire = AmqpMessageCodec.Encode(message);
            envelope = AmqpMessageCodec.DecodeEnvelope(wire);
        }
        catch (Exception exception) when (
            exception is not (OutOfMemoryException or StackOverflowException or OperationCanceledException))
        {
            error = InvalidCommand();
            return false;
        }

        if (envelope.Body.Kind != AmqpBodyKind.AmqpValue ||
            envelope.Body.Value is not DescribedType { Value: List<object?> fields } described)
        {
            error = InvalidCommand();
            return false;
        }

        if (Matches(described.Descriptor, DeclareCode, DeclareName))
        {
            if (fields.Count > 1)
            {
                error = InvalidCommand();
                return false;
            }

            bool hasGlobalId = fields.Count == 1 && fields[0] is not null;
            command = new NativeTransactionCommand(
                NativeTransactionCommandKind.Declare,
                hasGlobalId,
                TxnId: null,
                Fail: false);
            return true;
        }

        if (Matches(described.Descriptor, DischargeCode, DischargeName))
        {
            if (fields.Count is < 1 or > 2)
            {
                error = InvalidCommand();
                return false;
            }

            byte[]? txnId = fields[0] switch
            {
                null => null,
                byte[] bytes => bytes,
                _ => null,
            };
            if (fields[0] is not (null or byte[]))
            {
                error = InvalidCommand();
                return false;
            }

            if (txnId is not { Length: > 0 })
            {
                error = MissingTransactionId();
                return false;
            }

            bool fail = false;
            if (fields.Count == 2)
            {
                switch (fields[1])
                {
                    case null:
                        break;
                    case bool flag:
                        fail = flag;
                        break;
                    default:
                        error = InvalidCommand();
                        return false;
                }
            }

            command = new NativeTransactionCommand(
                NativeTransactionCommandKind.Discharge,
                HasGlobalId: false,
                txnId,
                fail);
            return true;
        }

        error = InvalidCommand();
        return false;
    }

    private static bool Matches(object? descriptor, ulong code, string name) => descriptor switch
    {
        ulong value => value == code,
        uint value => value == code,
        AmqpSymbol symbol => string.Equals(symbol.Value, name, StringComparison.Ordinal),
        string text => string.Equals(text, name, StringComparison.Ordinal),
        _ => false,
    };
}
