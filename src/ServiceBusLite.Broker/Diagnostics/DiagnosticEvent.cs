using System.Diagnostics;

namespace ServiceBusLite.Broker.Diagnostics;

public enum DiagnosticEventKind
{
    Published, Copied, Scheduled, Activated, Cancelled, Delivered, LockRenewed,
    Abandoned, LockExpired, Deferred, DeferredRetrieved, Completed, ReceivedAndDeleted,
    Expired, DeadLettered, Removed, FaultInjected, Forwarded, DeadLetterForwarded, Redriven,
    DuplicateSuppressed, Unmatched
}

/// <summary>
/// Strict W3C trace context extractor for retained diagnostic metadata.
/// Only accepts standard W3C traceparent/Diagnostic-Id headers and retains only the
/// 32-hex trace ID and header name; never retains tracestate, baggage or other properties.
/// </summary>
public static class DiagnosticTraceContext
{
    public static (string TraceId, string Source)? Extract(IReadOnlyDictionary<string, object?>? properties)
    {
        if (properties is null)
        {
            return null;
        }

        if (properties.TryGetValue("traceparent", out var traceparent) &&
            TryParseTraceParent(traceparent, out var traceId))
        {
            return (traceId, "traceparent");
        }

        if (properties.TryGetValue("Diagnostic-Id", out var diagnosticId) &&
            TryParseTraceParent(diagnosticId, out traceId))
        {
            return (traceId, "Diagnostic-Id");
        }

        return null;
    }

    public static bool TryNormalizeTraceId(string? value, out string traceId)
    {
        traceId = string.Empty;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        var trimmed = value.Trim();
        if (TryParseTraceParent(trimmed, out traceId))
        {
            return true;
        }

        if (trimmed.Length != 32)
        {
            return false;
        }

        bool anyNonZero = false;
        Span<char> normalized = stackalloc char[32];
        for (int i = 0; i < 32; i++)
        {
            char c = trimmed[i];
            if (c is >= '0' and <= '9')
            {
                normalized[i] = c;
                if (c != '0')
                {
                    anyNonZero = true;
                }
            }
            else if (c is >= 'a' and <= 'f')
            {
                normalized[i] = c;
                anyNonZero = true;
            }
            else if (c is >= 'A' and <= 'F')
            {
                normalized[i] = (char)(c + ('a' - 'A'));
                anyNonZero = true;
            }
            else
            {
                return false;
            }
        }

        if (!anyNonZero)
        {
            return false;
        }

        traceId = new string(normalized);
        return true;
    }

    private static bool TryParseTraceParent(object? value, out string traceId)
    {
        if (value is string { Length: 55 } id && id[2] == '-' && id[35] == '-' && id[52] == '-' &&
            ActivityContext.TryParse(id, traceState: null, isRemote: true, out var context) &&
            context != default)
        {
            traceId = context.TraceId.ToHexString();
            return true;
        }

        traceId = string.Empty;
        return false;
    }
}

/// <summary>
/// Create once per publish. Reuse for retries; create a distinct child for each routed copy or forwarding hop.
/// Public IDs longer than 128 characters are omitted, never used as instance keys.
/// </summary>
public sealed class DiagnosticMessage
{
    public DiagnosticMessage(
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string? traceId = null,
        string? traceSource = null)
    {
        InstanceId = Guid.NewGuid();
        RootInstanceId = InstanceId;
        MessageId = messageId is { Length: <= 128 } ? messageId : null;
        CorrelationId = correlationId is { Length: <= 128 } ? correlationId : null;
        Subject = subject is { Length: <= 128 } ? subject : null;
        if (DiagnosticTraceContext.TryNormalizeTraceId(traceId, out var normalized))
        {
            TraceId = normalized;
            TraceSource = traceSource is "traceparent" or "Diagnostic-Id" ? traceSource : null;
        }
    }

    public Guid InstanceId { get; }
    public Guid? ParentInstanceId { get; private init; }
    public Guid RootInstanceId { get; private init; }
    public string? MessageId { get; }
    public string? CorrelationId { get; }
    public string? Subject { get; }
    public string? TraceId { get; }
    public string? TraceSource { get; }

    public DiagnosticMessage CreateCopy() => CreateCopy(null, null, null);

    public DiagnosticMessage CreateCopy(string? messageId, string? correlationId, string? subject = null) =>
        new(messageId ?? MessageId, correlationId ?? CorrelationId, subject ?? Subject, TraceId, TraceSource)
        {
            ParentInstanceId = InstanceId,
            RootInstanceId = RootInstanceId
        };
}

public readonly record struct DiagnosticCursor(Guid BrokerInstanceId, long Position);

/// <summary>DeliveryAttempt is a per-instance attempt number, independent of any settlement token.</summary>
public sealed record DiagnosticEvent(
    DiagnosticCursor Cursor,
    DateTimeOffset TimestampUtc,
    DiagnosticEventKind Kind,
    DiagnosticMessage Message,
    string? EntityPath,
    long? SequenceNumber,
    int? DeliveryAttempt,
    string? RuleName,
    int? CapturedBodyBytes,
    string? FaultType = null,
    string? FaultRuleId = null,
    string? SourceEntityPath = null)
{
    public override string ToString() => $"{Cursor} {Kind}";
}

/// <summary>Inclusive missing positions in the current broker instance.</summary>
public readonly record struct DiagnosticGap(long First, long Last);

public sealed record DiagnosticPage(
    IReadOnlyList<DiagnosticEvent> Events,
    DiagnosticCursor Next,
    DiagnosticGap? Gap,
    bool BrokerChanged,
    bool Enabled);

/// <summary>Consistent point-in-time snapshot of retained diagnostic metadata (no bodies).</summary>
public sealed record DiagnosticSnapshot(
    Guid BrokerInstanceId,
    long Latest,
    long MissingThrough,
    bool Enabled,
    IReadOnlyList<DiagnosticEvent> Events);
