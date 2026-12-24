using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Transport;

internal static class NativeAddress
{
    private const string DeadLetterSuffix = "/$deadletterqueue";
    private const string TransferDeadLetterSuffix = "/$transfer/$deadletterqueue";

    internal static bool TryNormalize(string? address, out string normalized)
    {
        normalized = string.Empty;
        if (string.IsNullOrWhiteSpace(address))
        {
            return false;
        }

        string value = address.Trim();
        if (Uri.TryCreate(value, UriKind.Absolute, out Uri? uri) &&
            uri.Scheme is "amqp" or "amqps")
        {
            value = uri.AbsolutePath;
        }

        int query = value.IndexOf('?', StringComparison.Ordinal);
        if (query >= 0)
        {
            value = value[..query];
        }

        value = Uri.UnescapeDataString(value.Trim('/'));
        if (value.Length == 0)
        {
            return false;
        }

        normalized = value;
        return true;
    }

    internal static bool TrySplitDeadLetter(string normalized, out string parent) =>
        TrySplitDeadLetter(normalized, out parent, out _);

    internal static bool TrySplitDeadLetter(string normalized, out string parent, out bool isTransferDeadLetter)
    {
        // Check the transfer dead-letter suffix first because it also ends with /$deadletterqueue.
        if (normalized.EndsWith(TransferDeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            string candidate = normalized[..^TransferDeadLetterSuffix.Length].TrimEnd('/');
            if (candidate.Length > 0)
            {
                parent = candidate;
                isTransferDeadLetter = true;
                return true;
            }

            parent = normalized;
            isTransferDeadLetter = false;
            return false;
        }

        if (normalized.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            parent = normalized[..^DeadLetterSuffix.Length].TrimEnd('/');
            isTransferDeadLetter = false;
            return parent.Length > 0;
        }

        parent = normalized;
        isTransferDeadLetter = false;
        return false;
    }

    internal static string? GetClientAddress(AmqpLinkSettings settings, bool localReceiver)
    {
        return localReceiver
            ? (settings.Target as Target)?.Address?.ToString()
            : (settings.Source as Source)?.Address?.ToString();
    }

    internal static bool IsCbs(string normalized) =>
        string.Equals(normalized, "$cbs", StringComparison.OrdinalIgnoreCase);

    internal static bool IsManagement(string normalized) =>
        string.Equals(normalized, "$management", StringComparison.OrdinalIgnoreCase) ||
        normalized.EndsWith("/$management", StringComparison.OrdinalIgnoreCase);
}

internal static class NativeSessionFilter
{
    internal const string ExclusiveKey = "com.microsoft:session-filter";
    internal const string NonExclusiveKey = "com.microsoft:non-exclusive-session-filter";

    internal static bool HasFilter(Source? source)
    {
        FilterSet? filters = source?.FilterSet;
        if (filters is null)
        {
            return false;
        }

        foreach (KeyValuePair<MapKey, object> pair in filters)
        {
            if (IsSessionKey(pair.Key))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool TryRead(Source? source, out string? sessionId, out bool nonExclusive, out Error? error)
    {
        sessionId = null;
        nonExclusive = false;
        error = null;
        FilterSet? filters = source?.FilterSet;
        if (filters is null)
        {
            return true;
        }

        foreach (KeyValuePair<MapKey, object> pair in filters)
        {
            string? name = pair.Key.ToString();
            if (string.Equals(name, NonExclusiveKey, StringComparison.Ordinal))
            {
                nonExclusive = true;
                continue;
            }

            if (!string.Equals(name, ExclusiveKey, StringComparison.Ordinal))
            {
                continue;
            }

            if (pair.Value is null or string)
            {
                sessionId = pair.Value as string;
                continue;
            }

            error = InvalidFilter();
            return false;
        }

        return true;
    }

    internal static bool TrySetSessionId(Source source, string sessionId)
    {
        FilterSet? filters = source.FilterSet;
        if (filters is null)
        {
            return false;
        }

        MapKey[] keys = [.. filters.Select(pair => pair.Key)];
        foreach (MapKey key in keys)
        {
            if (!string.Equals(key.ToString(), ExclusiveKey, StringComparison.Ordinal))
            {
                continue;
            }

            filters[key] = sessionId;
            return true;
        }

        return false;
    }

    internal static Error InvalidFilter() =>
        new()
        {
            Condition = AmqpErrorCode.NotAllowed,
            Description = "The link contains an invalid session filter."
        };

    private static bool IsSessionKey(MapKey key)
    {
        string? name = key.ToString();
        return string.Equals(name, ExclusiveKey, StringComparison.Ordinal) ||
            string.Equals(name, NonExclusiveKey, StringComparison.Ordinal);
    }
}
