using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;

namespace ServiceBusLite.Testing;

/// <summary>Controls which optional metadata fields participate in flow baseline comparisons.</summary>
public sealed class MessageFlowComparisonOptions
{
    /// <summary>Include message <c>Subject</c> when matching routing paths. Defaults to <c>true</c>.</summary>
    public bool CompareSubject { get; set; } = true;

    /// <summary>Include SQL rule action expressions when matching <c>RuleMatched</c> hops. Defaults to <c>true</c>.</summary>
    public bool CompareRuleActions { get; set; } = true;

    /// <summary>Include terminal outcome reasons (such as dead-letter reasons) when comparing outcomes. Defaults to <c>true</c>.</summary>
    public bool CompareOutcomeReason { get; set; } = true;
}

/// <summary>Category of difference reported by <see cref="MessageFlowComparer.Compare"/>.</summary>
public enum MessageFlowDifferenceKind
{
    Missing,
    Extra,
    ChangedOutcome,
    IncompleteRecording,
}

/// <summary>One structured difference between an expected baseline and an actual recorded run.</summary>
public sealed record MessageFlowDifference(
    MessageFlowDifferenceKind Kind,
    MessageFlowPath? Path,
    MessageFlowOutcome? ExpectedOutcome,
    MessageFlowOutcome? ActualOutcome,
    int ExpectedCount,
    int ActualCount,
    string Description)
{
    public override string ToString() => Description;
}

/// <summary>Result of comparing an expected <see cref="MessageFlowBaseline"/> against an actual run.</summary>
public sealed record MessageFlowComparisonResult(
    IReadOnlyList<MessageFlowDifference> Differences)
{
    public bool IsMatch => Differences.Count == 0;

    public IReadOnlyList<MessageFlowDifference> Missing =>
        Filter(MessageFlowDifferenceKind.Missing);

    public IReadOnlyList<MessageFlowDifference> Extra =>
        Filter(MessageFlowDifferenceKind.Extra);

    public IReadOnlyList<MessageFlowDifference> ChangedOutcomes =>
        Filter(MessageFlowDifferenceKind.ChangedOutcome);

    public IReadOnlyList<MessageFlowDifference> IncompleteRecordings =>
        Filter(MessageFlowDifferenceKind.IncompleteRecording);

    public string FormatReport()
    {
        if (IsMatch)
        {
            return "Message flow comparison matched.";
        }

        var builder = new StringBuilder();
        builder.Append(CultureInfo.InvariantCulture,
            $"Message flow comparison failed with {Differences.Count} difference{(Differences.Count == 1 ? string.Empty : "s")}:");
        foreach (MessageFlowDifference difference in Differences)
        {
            builder.AppendLine();
            builder.Append("- ");
            builder.Append(difference.Description);
        }

        return builder.ToString();
    }

    public void ThrowIfMismatch()
    {
        if (!IsMatch)
        {
            throw new MessageFlowComparisonException(this);
        }
    }

    public override string ToString() => FormatReport();

    private ReadOnlyCollection<MessageFlowDifference> Filter(MessageFlowDifferenceKind kind)
    {
        var matches = new List<MessageFlowDifference>();
        foreach (MessageFlowDifference difference in Differences)
        {
            if (difference.Kind == kind)
            {
                matches.Add(difference);
            }
        }

        return Array.AsReadOnly(matches.ToArray());
    }
}

/// <summary>Thrown when a recorded message flow does not match its expected baseline or is incomplete.</summary>
public sealed class MessageFlowComparisonException : InvalidOperationException
{
    public MessageFlowComparisonException()
    {
    }

    public MessageFlowComparisonException(string message)
        : base(message)
    {
    }

    public MessageFlowComparisonException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    public MessageFlowComparisonException(MessageFlowComparisonResult result)
        : base((result ?? throw new ArgumentNullException(nameof(result))).FormatReport())
    {
        Result = result;
    }

    public MessageFlowComparisonResult? Result { get; }
}

/// <summary>
/// Compares recorded message flow baselines while ignoring generated identifiers, timestamps,
/// and ordering between independent branches. Incomplete recordings always fail comparison.
/// </summary>
public static class MessageFlowComparer
{
    private static readonly MessageFlowComparisonOptions DefaultOptions = new();

    public static MessageFlowComparisonResult Compare(
        MessageFlowBaseline expected,
        MessageFlowBaseline actual,
        MessageFlowComparisonOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(expected);
        ArgumentNullException.ThrowIfNull(actual);
        MessageFlowComparisonOptions effective = options ?? DefaultOptions;

        var differences = new List<MessageFlowDifference>();
        CheckCompleteness(expected, "Expected baseline", differences);
        CheckCompleteness(actual, "Actual recording", differences);

        Dictionary<MessageFlowPath, Dictionary<MessageFlowOutcome, int>> expectedByPath =
            GroupByPath(expected, effective);
        Dictionary<MessageFlowPath, Dictionary<MessageFlowOutcome, int>> actualByPath =
            GroupByPath(actual, effective);

        var allPaths = new HashSet<MessageFlowPath>(expectedByPath.Keys);
        allPaths.UnionWith(actualByPath.Keys);
        var sortedPaths = new List<MessageFlowPath>(allPaths);
        sortedPaths.Sort(MessageFlowCanonicalComparers.Path);

        foreach (MessageFlowPath path in sortedPaths)
        {
            expectedByPath.TryGetValue(path, out Dictionary<MessageFlowOutcome, int>? expectedOutcomes);
            actualByPath.TryGetValue(path, out Dictionary<MessageFlowOutcome, int>? actualOutcomes);
            ComparePath(path, expectedOutcomes, actualOutcomes, differences);
        }

        return new MessageFlowComparisonResult(Array.AsReadOnly(differences.ToArray()));
    }

    private static void CheckCompleteness(
        MessageFlowBaseline baseline,
        string label,
        List<MessageFlowDifference> differences)
    {
        bool incomplete = !baseline.IsComplete ||
            baseline.IsTruncated ||
            baseline.DroppedFlowCount > 0 ||
            baseline.DroppedStepCount > 0 ||
            baseline.IncompleteReasons.Count > 0;
        if (!incomplete)
        {
            return;
        }

        var parts = new List<string>();
        if (baseline.IncompleteReasons.Count > 0)
        {
            parts.Add(string.Join("; ", baseline.IncompleteReasons));
        }

        if (baseline.IsTruncated || baseline.DroppedFlowCount > 0 || baseline.DroppedStepCount > 0)
        {
            parts.Add(string.Create(
                CultureInfo.InvariantCulture,
                $"dropped {baseline.DroppedFlowCount} flow(s) and {baseline.DroppedStepCount} step(s)"));
        }

        string detail = parts.Count == 0 ? "recording was not completed." : string.Join(" ", parts);
        differences.Add(new MessageFlowDifference(
            MessageFlowDifferenceKind.IncompleteRecording,
            Path: null,
            ExpectedOutcome: null,
            ActualOutcome: null,
            ExpectedCount: 0,
            ActualCount: 0,
            Description: $"IncompleteRecording: {label} is incomplete: {detail}"));
    }

    private static Dictionary<MessageFlowPath, Dictionary<MessageFlowOutcome, int>> GroupByPath(
        MessageFlowBaseline baseline,
        MessageFlowComparisonOptions options)
    {
        var grouped = new Dictionary<MessageFlowPath, Dictionary<MessageFlowOutcome, int>>();
        foreach (MessageFlowPathOutcome entry in baseline.Entries)
        {
            MessageFlowPath path = NormalizePath(entry.Path, options);
            MessageFlowOutcome outcome = NormalizeOutcome(entry.Outcome, options);
            if (!grouped.TryGetValue(path, out Dictionary<MessageFlowOutcome, int>? outcomes))
            {
                outcomes = [];
                grouped.Add(path, outcomes);
            }

            outcomes[outcome] = outcomes.TryGetValue(outcome, out int existing)
                ? checked(existing + entry.Count)
                : entry.Count;
        }

        return grouped;
    }

    private static MessageFlowPath NormalizePath(MessageFlowPath path, MessageFlowComparisonOptions options)
    {
        string? subject = options.CompareSubject ? path.Subject : null;
        if (options.CompareRuleActions && options.CompareOutcomeReason)
        {
            return string.Equals(subject, path.Subject, StringComparison.Ordinal)
                ? path
                : new MessageFlowPath(subject, path.Hops);
        }

        var hops = new MessageFlowHop[path.Hops.Count];
        for (int index = 0; index < hops.Length; index++)
        {
            MessageFlowHop hop = path.Hops[index];
            hops[index] = hop with
            {
                Action = options.CompareRuleActions ? hop.Action : null,
                Reason = options.CompareOutcomeReason ? hop.Reason : null,
            };
        }

        return new MessageFlowPath(subject, Array.AsReadOnly(hops));
    }

    private static MessageFlowOutcome NormalizeOutcome(
        MessageFlowOutcome outcome,
        MessageFlowComparisonOptions options) =>
        options.CompareOutcomeReason || outcome.Reason is null
            ? outcome
            : outcome with { Reason = null };

    private static void ComparePath(
        MessageFlowPath path,
        Dictionary<MessageFlowOutcome, int>? expectedOutcomes,
        Dictionary<MessageFlowOutcome, int>? actualOutcomes,
        List<MessageFlowDifference> differences)
    {
        var remainingExpected = new List<OutcomeRemaining>();
        var remainingActual = new List<OutcomeRemaining>();

        if (expectedOutcomes is not null)
        {
            var sortedExpected = new List<MessageFlowOutcome>(expectedOutcomes.Keys);
            sortedExpected.Sort(MessageFlowCanonicalComparers.Outcome);
            foreach (MessageFlowOutcome outcome in sortedExpected)
            {
                int expectedCount = expectedOutcomes[outcome];
                int actualCount = actualOutcomes is not null && actualOutcomes.TryGetValue(outcome, out int found)
                    ? found
                    : 0;
                if (expectedCount > actualCount)
                {
                    remainingExpected.Add(new OutcomeRemaining(
                        outcome,
                        expectedCount - actualCount,
                        expectedCount,
                        actualCount));
                }
            }
        }

        if (actualOutcomes is not null)
        {
            var sortedActual = new List<MessageFlowOutcome>(actualOutcomes.Keys);
            sortedActual.Sort(MessageFlowCanonicalComparers.Outcome);
            foreach (MessageFlowOutcome outcome in sortedActual)
            {
                int actualCount = actualOutcomes[outcome];
                int expectedCount = expectedOutcomes is not null && expectedOutcomes.TryGetValue(outcome, out int found)
                    ? found
                    : 0;
                if (actualCount > expectedCount)
                {
                    remainingActual.Add(new OutcomeRemaining(
                        outcome,
                        actualCount - expectedCount,
                        expectedCount,
                        actualCount));
                }
            }
        }

        bool pairedChangedOutcomes = false;
        int expIndex = 0;
        int actIndex = 0;
        while (expIndex < remainingExpected.Count && actIndex < remainingActual.Count)
        {
            OutcomeRemaining exp = remainingExpected[expIndex];
            OutcomeRemaining act = remainingActual[actIndex];
            int changedCount = Math.Min(exp.Remaining, act.Remaining);
            pairedChangedOutcomes = true;
            differences.Add(new MessageFlowDifference(
                MessageFlowDifferenceKind.ChangedOutcome,
                path,
                exp.Outcome,
                act.Outcome,
                changedCount,
                changedCount,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"ChangedOutcome (count {changedCount}): {path}: expected {exp.Outcome}, actual {act.Outcome}")));

            exp.Remaining -= changedCount;
            act.Remaining -= changedCount;
            if (exp.Remaining == 0)
            {
                expIndex++;
            }

            if (act.Remaining == 0)
            {
                actIndex++;
            }
        }

        while (expIndex < remainingExpected.Count)
        {
            OutcomeRemaining exp = remainingExpected[expIndex++];
            int reportExpected = pairedChangedOutcomes ? exp.Remaining : exp.TotalExpected;
            int reportActual = pairedChangedOutcomes ? 0 : exp.TotalActual;
            differences.Add(new MessageFlowDifference(
                MessageFlowDifferenceKind.Missing,
                path,
                exp.Outcome,
                ActualOutcome: null,
                reportExpected,
                reportActual,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Missing (expected {reportExpected}, actual {reportActual}): {path} => {exp.Outcome}")));
        }

        while (actIndex < remainingActual.Count)
        {
            OutcomeRemaining act = remainingActual[actIndex++];
            int reportExpected = pairedChangedOutcomes ? 0 : act.TotalExpected;
            int reportActual = pairedChangedOutcomes ? act.Remaining : act.TotalActual;
            differences.Add(new MessageFlowDifference(
                MessageFlowDifferenceKind.Extra,
                path,
                ExpectedOutcome: null,
                act.Outcome,
                reportExpected,
                reportActual,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Extra (expected {reportExpected}, actual {reportActual}): {path} => {act.Outcome}")));
        }
    }

    private sealed class OutcomeRemaining(
        MessageFlowOutcome outcome,
        int remaining,
        int totalExpected,
        int totalActual)
    {
        public MessageFlowOutcome Outcome { get; } = outcome;
        public int Remaining { get; set; } = remaining;
        public int TotalExpected { get; } = totalExpected;
        public int TotalActual { get; } = totalActual;
    }
}
