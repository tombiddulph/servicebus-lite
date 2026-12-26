using System.Collections.ObjectModel;
using System.Diagnostics.CodeAnalysis;

namespace ServiceBusLite.Testing;

/// <summary>JSON value kinds tracked by opt-in synthetic event shape inspection.</summary>
[SuppressMessage("Naming", "CA1720:Identifier contains type name",
    Justification = "JSON value kind names match RFC 8259 and System.Text.Json.JsonValueKind.")]
public enum EventJsonValueKind
{
    Null,
    Boolean,
    Number,
    String,
    Array,
    Object,
}

/// <summary>Outcome of observing one message or payload in an <see cref="EventShapeCollector"/>.</summary>
public enum EventShapeObservationStatus
{
    Observed,
    IgnoredEventTypeMismatch,
    MalformedJson,
    SkippedOversized,
    SkippedSampleLimit,
}

/// <summary>Extracts an event type identifier from an <see cref="InspectedMessage"/>.</summary>
public sealed class EventTypeSelector
{
    private readonly Func<InspectedMessage, string?> _selector;

    private EventTypeSelector(string description, Func<InspectedMessage, string?> selector)
    {
        Description = description;
        _selector = selector;
    }

    /// <summary>Human-readable description of how the event type is selected.</summary>
    public string Description { get; }

    /// <summary>Selects the event type from <see cref="InspectedMessage.Subject"/>.</summary>
    public static EventTypeSelector FromSubject() =>
        new("Subject", static message => message.Subject);

    /// <summary>Selects the event type from a string-valued application property.</summary>
    public static EventTypeSelector FromApplicationProperty(string propertyName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(propertyName);
        string name = propertyName.Trim();
        return new($"ApplicationProperty:{name}", message =>
            message.ApplicationProperties.TryGetValue(name, out object? value) && value is string text
                ? text
                : null);
    }

    /// <summary>Selects the event type using a caller-supplied delegate.</summary>
    public static EventTypeSelector FromCustom(Func<InspectedMessage, string?> selector)
    {
        ArgumentNullException.ThrowIfNull(selector);
        return new("Custom", selector);
    }

    /// <summary>Extracts the event type from <paramref name="message"/>, or <see langword="null"/> if absent.</summary>
    public string? Select(InspectedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return _selector(message);
    }
}

/// <summary>
/// Configuration for explicit, opt-in local JSON event shape inspection.
/// Inspection is off by default (<see cref="Enabled"/> must be set to <see langword="true"/>)
/// and is intended for synthetic test data only.
/// </summary>
public sealed class EventShapeOptions
{
    /// <summary>Default maximum UTF-8 JSON payload size in bytes (256 KiB).</summary>
    public const int DefaultMaxPayloadBytes = 256 * 1024;

    /// <summary>Default maximum JSON nesting depth inspected.</summary>
    public const int DefaultMaxDepth = 16;

    /// <summary>Maximum allowed value for <see cref="MaxDepth"/>.</summary>
    public const int MaxSupportedDepth = 64;

    /// <summary>Default maximum number of distinct field paths retained per summary.</summary>
    public const int DefaultMaxDistinctFields = 256;

    /// <summary>Default maximum length of any single tracked field path.</summary>
    public const int DefaultMaxFieldPathLength = 256;

    /// <summary>Default maximum number of matched samples inspected per collector.</summary>
    public const int DefaultMaxSamples = 1_000;

    /// <summary>Default maximum number of elements inspected per JSON array instance.</summary>
    public const int DefaultMaxArrayElementsPerArray = 1_024;

    /// <summary>
    /// Opts in to local JSON event shape inspection. Disabled by default; never enabled implicitly.
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Selected topic or entity path that scopes the inspection (for example, <c>parcels</c>,
    /// <c>parcels/Subscriptions/warehouse</c>, or a queue name).
    /// </summary>
    public string EntityPath { get; set; } = string.Empty;

    /// <summary>Selected event type name to match (for example, <c>ParcelWeighed</c>).</summary>
    public string EventType { get; set; } = string.Empty;

    /// <summary>String comparison used when matching <see cref="EventType"/>.</summary>
    public StringComparison EventTypeComparison { get; set; } = StringComparison.Ordinal;

    /// <summary>How the event type is extracted from inspected messages. Defaults to <see cref="EventTypeSelector.FromSubject"/>.</summary>
    public EventTypeSelector EventTypeSelector { get; set; } = EventTypeSelector.FromSubject();

    /// <summary>
    /// Optional allowlist of JSON field paths to record (exact paths such as <c>weight</c> or
    /// <c>items[].sku</c>, or subtree wildcards such as <c>dimensions.*</c>). When non-null, any
    /// non-allowlisted field name is discarded immediately and never stored or exported.
    /// </summary>
    public IReadOnlyCollection<string>? AllowedFieldPaths { get; set; }

    /// <summary>Maximum UTF-8 payload byte length accepted for JSON parsing.</summary>
    public int MaxPayloadBytes { get; set; } = DefaultMaxPayloadBytes;

    /// <summary>Maximum JSON nesting depth traversed (1 to 64).</summary>
    public int MaxDepth { get; set; } = DefaultMaxDepth;

    /// <summary>Maximum number of distinct JSON field paths tracked.</summary>
    public int MaxDistinctFields { get; set; } = DefaultMaxDistinctFields;

    /// <summary>Maximum character length of a single tracked field path.</summary>
    public int MaxFieldPathLength { get; set; } = DefaultMaxFieldPathLength;

    /// <summary>Maximum number of matched samples processed by the collector.</summary>
    public int MaxSamples { get; set; } = DefaultMaxSamples;

    /// <summary>Maximum number of elements inspected within each JSON array value.</summary>
    public int MaxArrayElementsPerArray { get; set; } = DefaultMaxArrayElementsPerArray;

    internal ValidatedEventShapeOptions Validate()
    {
        if (!Enabled)
        {
            throw new InvalidOperationException(
                "Event shape inspection is disabled by default. Set EventShapeOptions.Enabled = true to opt in explicitly.");
        }

        if (string.IsNullOrWhiteSpace(EntityPath))
        {
            throw new ArgumentException("Set EventShapeOptions.EntityPath to a topic or entity path.", nameof(EntityPath));
        }

        if (string.IsNullOrWhiteSpace(EventType))
        {
            throw new ArgumentException("Set EventShapeOptions.EventType to the event type to inspect.", nameof(EventType));
        }

        if (!Enum.IsDefined(EventTypeComparison))
        {
            throw new ArgumentOutOfRangeException(nameof(EventTypeComparison));
        }

        ArgumentNullException.ThrowIfNull(EventTypeSelector);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxDepth, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxDepth, MaxSupportedDepth);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDistinctFields);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxFieldPathLength);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxSamples);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxArrayElementsPerArray);

        FieldPathAllowlist? allowlist = AllowedFieldPaths is null
            ? null
            : FieldPathAllowlist.Create(AllowedFieldPaths);

        return new ValidatedEventShapeOptions(
            EntityPath.Trim(),
            EventType.Trim(),
            EventTypeComparison,
            EventTypeSelector,
            allowlist,
            MaxPayloadBytes,
            MaxDepth,
            MaxDistinctFields,
            MaxFieldPathLength,
            MaxSamples,
            MaxArrayElementsPerArray);
    }
}

internal sealed record ValidatedEventShapeOptions(
    string EntityPath,
    string EventType,
    StringComparison EventTypeComparison,
    EventTypeSelector EventTypeSelector,
    FieldPathAllowlist? Allowlist,
    int MaxPayloadBytes,
    int MaxDepth,
    int MaxDistinctFields,
    int MaxFieldPathLength,
    int MaxSamples,
    int MaxArrayElementsPerArray);

/// <summary>Truncation and filtering telemetry recorded while collecting an event shape summary.</summary>
public sealed record EventShapeTruncation(
    bool SampleLimitReached,
    bool FieldLimitReached,
    bool DepthLimitReached,
    bool FieldPathLengthLimitReached,
    bool ArrayElementLimitReached,
    int OversizedSamplesSkipped,
    int OmittedFieldObservationCount,
    int FilteredFieldObservationCount)
{
    public bool AnyLimitReached =>
        SampleLimitReached ||
        FieldLimitReached ||
        DepthLimitReached ||
        FieldPathLengthLimitReached ||
        ArrayElementLimitReached ||
        OversizedSamplesSkipped > 0;
}

/// <summary>
/// Observed JSON value kinds and sample counts for a single field path.
/// Contains metadata only — never sample values or message bodies.
/// </summary>
public sealed record EventFieldShape(
    string Path,
    int PresentSampleCount,
    int MissingSampleCount,
    int NullSampleCount,
    int NonNullSampleCount,
    IReadOnlyList<EventJsonValueKind> ObservedKinds,
    IReadOnlyDictionary<EventJsonValueKind, int> KindSampleCounts)
{
    public bool HasNull => NullSampleCount > 0;
    public bool HasMissing => MissingSampleCount > 0;
    public bool HasMixedTypes => ObservedKinds.Count > 1;
    public bool HasMixedNonNullTypes => CountNonNullKinds(ObservedKinds) > 1;

    private static int CountNonNullKinds(IReadOnlyList<EventJsonValueKind> kinds)
    {
        int count = 0;
        foreach (EventJsonValueKind kind in kinds)
        {
            if (kind != EventJsonValueKind.Null)
            {
                count++;
            }
        }

        return count;
    }
}

/// <summary>
/// Immutable, exportable summary of observed JSON field paths and value kinds for one selected
/// topic/entity and event type. Summaries are descriptive only (samples cannot establish required
/// fields or replace an authoritative contract) and contain no sample values or message bodies.
/// </summary>
public sealed record EventShapeSummary(
    string EntityPath,
    string EventType,
    int TotalMatchedMessageCount,
    int IgnoredMessageCount,
    int ValidSampleCount,
    int MalformedSampleCount,
    int OversizedSampleCount,
    int SkippedBySampleLimitCount,
    int DepthTruncatedSampleCount,
    bool AllowlistApplied,
    EventShapeTruncation Truncation,
    IReadOnlyDictionary<EventJsonValueKind, int> RootKindCounts,
    IReadOnlyList<EventFieldShape> Fields)
{
    /// <summary>Looks up a field summary by exact JSON path.</summary>
    public bool TryGetField(string path, out EventFieldShape field)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        foreach (EventFieldShape candidate in Fields)
        {
            if (string.Equals(candidate.Path, path, StringComparison.Ordinal))
            {
                field = candidate;
                return true;
            }
        }

        field = null!;
        return false;
    }

    /// <summary>Compares this baseline summary against <paramref name="candidate"/>.</summary>
    public EventShapeComparison CompareTo(EventShapeSummary candidate) =>
        EventShapeComparer.Compare(this, candidate);

    /// <summary>Exports this summary to JSON without any sample values or message bodies.</summary>
    public string ToJson(bool indented = false) =>
        EventShapeExporter.ToJson(this, indented);

    /// <summary>Formats a concise human-readable report containing paths, kinds, and counts only.</summary>
    public string FormatReport() =>
        EventShapeExporter.FormatReport(this);

    public override string ToString() =>
        $"EventShapeSummary({EntityPath} / {EventType}: valid={ValidSampleCount}, malformed={MalformedSampleCount}, fields={Fields.Count})";
}

/// <summary>Describes an observed JSON value kind change at one field path between two sample sets.</summary>
public sealed record EventFieldTypeChange(
    string Path,
    EventFieldShape BaselineField,
    EventFieldShape CandidateField,
    IReadOnlyList<EventJsonValueKind> BaselineKinds,
    IReadOnlyList<EventJsonValueKind> CandidateKinds,
    IReadOnlyList<EventJsonValueKind> AddedKinds,
    IReadOnlyList<EventJsonValueKind> RemovedKinds)
{
    /// <summary>True when the only difference between observed kind sets is <see cref="EventJsonValueKind.Null"/>.</summary>
    public bool IsNullabilityOnlyChange =>
        (AddedKinds.Count > 0 || RemovedKinds.Count > 0) &&
        OnlyNull(AddedKinds) &&
        OnlyNull(RemovedKinds);

    /// <summary>True when any non-null JSON value kind was added or removed.</summary>
    public bool HasNonNullTypeConflict => !IsNullabilityOnlyChange;

    private static bool OnlyNull(IReadOnlyList<EventJsonValueKind> kinds)
    {
        foreach (EventJsonValueKind kind in kinds)
        {
            if (kind != EventJsonValueKind.Null)
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>
/// Describes a change in presence/missingness between two sample sets for a field whose observed
/// JSON value kinds remained identical.
/// </summary>
public sealed record EventFieldPresenceChange(
    string Path,
    EventFieldShape BaselineField,
    EventFieldShape CandidateField);

/// <summary>
/// Result of comparing a baseline <see cref="EventShapeSummary"/> with a candidate summary.
/// Contains structural metadata and sample counts only — never sample values or message bodies.
/// </summary>
public sealed record EventShapeComparison(
    string BaselineEntityPath,
    string CandidateEntityPath,
    string EventType,
    int BaselineValidSampleCount,
    int CandidateValidSampleCount,
    int BaselineMalformedSampleCount,
    int CandidateMalformedSampleCount,
    bool RootKindsChanged,
    IReadOnlyList<EventJsonValueKind> BaselineRootKinds,
    IReadOnlyList<EventJsonValueKind> CandidateRootKinds,
    IReadOnlyList<EventFieldShape> AddedFields,
    IReadOnlyList<EventFieldShape> AbsentFields,
    IReadOnlyList<EventFieldTypeChange> TypeChanges,
    IReadOnlyList<EventFieldPresenceChange> PresenceChanges,
    EventShapeSummary Baseline,
    EventShapeSummary Candidate)
{
    public bool HasDifferences =>
        RootKindsChanged ||
        AddedFields.Count > 0 ||
        AbsentFields.Count > 0 ||
        TypeChanges.Count > 0;

    /// <summary>Exports this comparison to JSON without any sample values or message bodies.</summary>
    public string ToJson(bool indented = false) =>
        EventShapeExporter.ToJson(this, indented);

    /// <summary>Formats a concise human-readable comparison report without sample values or bodies.</summary>
    public string FormatReport() =>
        EventShapeExporter.FormatReport(this);

    public override string ToString() =>
        $"EventShapeComparison({EventType}: baseline={BaselineValidSampleCount}, candidate={CandidateValidSampleCount}, " +
        $"added={AddedFields.Count}, absent={AbsentFields.Count}, typeChanges={TypeChanges.Count})";
}

internal sealed class FieldPathAllowlist
{
    private readonly HashSet<string> _exactPaths;
    private readonly string[] _wildcardPrefixes;

    private FieldPathAllowlist(HashSet<string> exactPaths, string[] wildcardPrefixes)
    {
        _exactPaths = exactPaths;
        _wildcardPrefixes = wildcardPrefixes;
    }

    internal static FieldPathAllowlist Create(IReadOnlyCollection<string> entries)
    {
        var exact = new HashSet<string>(StringComparer.Ordinal);
        var wildcards = new HashSet<string>(StringComparer.Ordinal);

        foreach (string entry in entries)
        {
            if (string.IsNullOrWhiteSpace(entry))
            {
                throw new ArgumentException("Allowlist entries must be non-empty field paths.", nameof(entries));
            }

            string trimmed = entry.Trim();
            if (string.Equals(trimmed, "*", StringComparison.Ordinal))
            {
                throw new ArgumentException(
                    "Bare '*' is not permitted in AllowedFieldPaths. Omit AllowedFieldPaths to inspect all fields, or specify an explicit path or '<prefix>.*' subtree.",
                    nameof(entries));
            }

            if (trimmed.EndsWith(".*", StringComparison.Ordinal))
            {
                string prefix = trimmed[..^2];
                if (string.IsNullOrWhiteSpace(prefix))
                {
                    throw new ArgumentException(
                        $"Allowlist wildcard '{entry}' must include a non-empty path prefix before '.*'.",
                        nameof(entries));
                }

                wildcards.Add(prefix);
            }
            else
            {
                exact.Add(trimmed);
            }
        }

        return new FieldPathAllowlist(exact, [.. wildcards]);
    }

    internal bool IsAllowed(string path)
    {
        if (_exactPaths.Contains(path))
        {
            return true;
        }

        foreach (string prefix in _wildcardPrefixes)
        {
            if (IsDescendantOf(path, prefix))
            {
                return true;
            }
        }

        return false;
    }

    internal bool ShouldDescendInto(string path)
    {
        foreach (string prefix in _wildcardPrefixes)
        {
            if (string.Equals(path, prefix, StringComparison.Ordinal) ||
                IsDescendantOf(path, prefix) ||
                IsDescendantOf(prefix, path))
            {
                return true;
            }
        }

        foreach (string exact in _exactPaths)
        {
            if (IsDescendantOf(exact, path))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsDescendantOf(string path, string ancestor) =>
        path.Length > ancestor.Length &&
        path.StartsWith(ancestor, StringComparison.Ordinal) &&
        (path[ancestor.Length] == '.' || path[ancestor.Length] == '[');
}

internal static class EventShapeReadOnlyHelpers
{
    internal static ReadOnlyDictionary<EventJsonValueKind, int> FreezeKindCounts(
        Dictionary<EventJsonValueKind, int> counts)
    {
        var ordered = new Dictionary<EventJsonValueKind, int>(counts.Count);
        foreach (EventJsonValueKind kind in Enum.GetValues<EventJsonValueKind>())
        {
            if (counts.TryGetValue(kind, out int value) && value > 0)
            {
                ordered[kind] = value;
            }
        }

        return new ReadOnlyDictionary<EventJsonValueKind, int>(ordered);
    }

    internal static IReadOnlyList<EventJsonValueKind> FreezeKinds(
        IEnumerable<EventJsonValueKind> kinds)
    {
        EventJsonValueKind[] sorted = [.. kinds.Distinct().OrderBy(static kind => (int)kind)];
        return Array.AsReadOnly(sorted);
    }
}
