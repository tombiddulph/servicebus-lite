using System.Diagnostics;
using BrokerStepKind = ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind;

namespace ServiceBusLite.Testing;

/// <summary>An ordered sequence of destinations and the expected outcome for each matching copy.</summary>
public sealed record MessageJourneyPath(
    IReadOnlyList<string> Destinations,
    MessageFlowOutcomeKind Outcome,
    int Count = 1
);

/// <summary>Composable expectations for a single observed publication.</summary>
public sealed class MessageJourneyExpectation
{
    private readonly List<MessageJourneyPath> _paths = [];
    private readonly List<string> _excluded = [];

    /// <summary>Expect exactly <paramref name="count"/> copies passing through the destinations in order.</summary>
    public MessageJourneyExpectation ExpectPath(
        MessageFlowOutcomeKind outcome,
        int count,
        params string[] destinations
    )
    {
        ArgumentNullException.ThrowIfNull(destinations);
        if (count <= 0 || destinations.Length == 0 || destinations.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException(
                "A path requires a positive count and non-empty destinations."
            );
        }

        _paths.Add(
            new MessageJourneyPath(Array.AsReadOnly((string[])destinations.Clone()), outcome, count)
        );
        return this;
    }

    /// <summary>Forbid any copy from reaching a destination during the observation window.</summary>
    public MessageJourneyExpectation ExcludeDestination(string destination)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        _excluded.Add(destination);
        return this;
    }

    internal MessageJourneyPath[] Paths => [.. _paths];
    internal string[] Excluded => [.. _excluded];
}

/// <summary>A journey expectation did not match the retained history.</summary>
public sealed class MessageJourneyException(string message) : Exception(message);

public sealed partial class MessageFlowRecordingScope
{
    /// <summary>
    /// Waits for expectations about one publication captured by this recording. The recording must
    /// start before the send. Message IDs select only published roots, never correlated sends or
    /// rewritten copy IDs. Duplicate published IDs are ambiguous.
    /// </summary>
    /// <param name="messageId">The original published message ID.</param>
    /// <param name="expectation">Paths, exact copy counts, outcomes and excluded destinations.</param>
    /// <param name="timeout">Maximum total wait, including the observation window.</param>
    /// <param name="observationWindow">Minimum time from invocation during which history is observed; required for exclusions.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    public async Task AssertJourneyAsync(
        string messageId,
        MessageJourneyExpectation expectation,
        TimeSpan timeout,
        TimeSpan observationWindow = default,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentNullException.ThrowIfNull(expectation);
        if (
            timeout <= TimeSpan.Zero
            || observationWindow < TimeSpan.Zero
            || observationWindow > timeout
        )
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeout),
                "Timeout must be positive and include the observation window."
            );
        }

        MessageJourneyPath[] paths = expectation.Paths;
        string[] excluded = expectation.Excluded;
        if (excluded.Length != 0 && observationWindow <= TimeSpan.Zero)
        {
            throw new ArgumentException(
                "Excluded destinations require a positive observation window.",
                nameof(observationWindow)
            );
        }

        var clock = Stopwatch.StartNew();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            string? difference;
            lock (_sync)
            {
                if (!_active || _truncated || _incompleteReasons.Count != 0)
                {
                    throw new MessageJourneyException(
                        "Incomplete history: recording is stopped, invalidated or truncated. "
                            + string.Join(" ", _incompleteReasons)
                    );
                }

                var matches = _flows
                    .Values.Where(flow =>
                        flow.Steps.Any(step =>
                            step.Kind == BrokerStepKind.Published && step.MessageId == messageId
                        )
                    )
                    .ToArray();
                if (
                    matches.Length > 1
                    || matches.Any(flow =>
                        flow.Steps.Count(step =>
                            step.Kind == BrokerStepKind.Published && step.MessageId == messageId
                        ) > 1
                    )
                )
                {
                    throw new MessageJourneyException(
                        "Ambiguous publication identity: more than one publication has the requested message ID."
                    );
                }

                if (matches.Length == 0)
                {
                    difference = "Missing publication.";
                }
                else
                {
                    var branches = BuildFlowBranches(matches[0].Steps);
                    var differences = new List<string>();
                    foreach (MessageJourneyPath path in paths)
                    {
                        var matching = branches
                            .Where(branch => Matches(branch.Path, path.Destinations))
                            .ToArray();
                        if (matching.Length != path.Count)
                        {
                            differences.Add(
                                $"Path {string.Join(" -> ", path.Destinations)}: expected {path.Count} copies, observed {matching.Length}."
                            );
                        }

                        int wrong = matching.Count(branch => branch.Outcome.Kind != path.Outcome);
                        if (wrong != 0)
                        {
                            differences.Add(
                                $"Path {string.Join(" -> ", path.Destinations)}: expected {path.Outcome}, observed "
                                    + string.Join(
                                        ", ",
                                        matching
                                            .Where(branch => branch.Outcome.Kind != path.Outcome)
                                            .GroupBy(branch => branch.Outcome.Kind)
                                            .Select(group => $"{group.Key} x{group.Count()}")
                                    )
                                    + "."
                            );
                        }
                    }

                    foreach (string destination in excluded)
                    {
                        int count = branches.Count(branch => Matches(branch.Path, [destination]));
                        if (count != 0)
                        {
                            differences.Add(
                                $"Excluded destination {destination}: observed {count} copies."
                            );
                        }
                    }

                    difference =
                        differences.Count == 0
                            ? null
                            : string.Join(Environment.NewLine, differences);
                }
            }

            if (difference is null && clock.Elapsed >= observationWindow)
            {
                return;
            }

            TimeSpan remaining = timeout - clock.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                throw new MessageJourneyException(
                    "Message journey mismatch:"
                        + Environment.NewLine
                        + (difference ?? "Observation window did not complete.")
                );
            }

            await Task.Delay(
                    remaining < TimeSpan.FromMilliseconds(20)
                        ? remaining
                        : TimeSpan.FromMilliseconds(20),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private static bool Matches(MessageFlowPath path, IReadOnlyList<string> destinations)
    {
        int index = 0;
        foreach (MessageFlowHop hop in path.Hops)
        {
            if (string.Equals(hop.TargetEntity, destinations[index], StringComparison.Ordinal))
            {
                index++;
                if (index == destinations.Count)
                {
                    return true;
                }
            }
        }

        return false;
    }
}
