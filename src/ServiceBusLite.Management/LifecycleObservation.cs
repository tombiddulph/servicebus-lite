namespace ServiceBusLite.Management;

/// <summary>A conservative interpretation of retained trace metadata, not a live queue state.</summary>
public sealed record LifecycleObservation(
    string State,
    string Explanation,
    MessageTraceEvent? Evidence,
    bool Incomplete = false
);

/// <summary>Interprets only events returned by a trace; never receives or settles a message.</summary>
public static class LifecycleDiagnostics
{
    public static LifecycleObservation Observe(MessageTraceResult trace)
    {
        ArgumentNullException.ThrowIfNull(trace);
        return ObserveCore(trace) with
        {
            Incomplete = trace.MissingThrough > 0 || !trace.CaptureEnabled || trace.EventsTruncated || trace.CandidatesTruncated
        };
    }

    private static LifecycleObservation ObserveCore(MessageTraceResult trace)
    {
        if (trace.Resolution == MessageTraceResolution.Ambiguous)
        {
            return new(
                "Ambiguous",
                "Multiple publications match. Select a publication before interpreting its history.",
                null
            );
        }

        if (trace.Resolution == MessageTraceResolution.NotFound)
        {
            return new(
                "Unknown",
                "No matching retained event establishes what happened. An empty queue does not establish completion.",
                null
            );
        }

        if (trace.EventsTruncated)
        {
            return new(
                "Incomplete",
                "The returned events are truncated, so the latest observation is not available.",
                null
            );
        }

        if (trace.BrokerObservedEvents.Count == 0)
        {
            return new(
                "Unknown",
                "No matching retained event establishes what happened. An empty queue does not establish completion.",
                null
            );
        }

        MessageTraceEvent last = trace.BrokerObservedEvents[^1];
        string? state = last.Result switch
        {
            "Completed" => "Completed",
            "ReceivedAndDeleted" => "ReceivedAndDeleted",
            "Expired" => "Expired",
            "DeadLettered" => "DeadLettered",
            "Forwarded" or "DeadLetterForwarded" => "Forwarded",
            "Deferred" => "Deferred",
            "Scheduled" => "Scheduled",
            "DuplicateSuppressed" => "DuplicateSuppressed",
            "Unmatched" => "Unmatched",
            "Delivered" or "DeferredRetrieved" or "LockRenewed" => "Delivered",
            "Cancelled" => "Cancelled",
            "Removed" => "Removed",
            _ => null,
        };

        if (state is null)
        {
            return new(
                "Unknown",
                "The latest retained event does not establish a more specific lifecycle state.",
                last
            );
        }

        if (state == "Delivered")
        {
            return new(state, "A delivery or lock renewal was observed; the lock may have expired or been released since. This is not a live lock check.", last);
        }

        string caveat =
            trace.MissingThrough > 0 || !trace.CaptureEnabled
                ? " History is incomplete or capture is disabled; later or earlier events may be missing."
                : " This is the last retained observation for one broker-observed copy, not a live state.";
        return new(
            state,
            "The retained event supports this observation; it does not prove delivery to an external system."
                + caveat,
            last
        );
    }
}
