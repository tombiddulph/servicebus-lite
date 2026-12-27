using System.Buffers;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using BrokerFlowTracker = ServiceBusLite.Broker.Diagnostics.MessageFlowTracker;
using BrokerStepKind = ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind;

namespace ServiceBusLite.Testing;

/// <summary>
/// Bounds and configuration for a scoped message flow recording created by
/// <see cref="ServiceBusLiteHost.StartFlowRecording"/>.
/// Flow recordings exclude message payloads and are separate from restorable broker snapshots.
/// </summary>
public sealed class MessageFlowRecordingOptions
{
    public const int DefaultMaxFlows = 1_000;
    public const int DefaultMaxSteps = 10_000;
    public const int DefaultMaxStepsPerFlow = 256;

    /// <summary>Maximum number of distinct message flows recorded before truncating.</summary>
    public int MaxFlows { get; set; } = DefaultMaxFlows;

    /// <summary>Maximum total number of flow steps recorded across the scope before truncating.</summary>
    public int MaxSteps { get; set; } = DefaultMaxSteps;

    /// <summary>Maximum number of steps recorded for any single flow before truncating.</summary>
    public int MaxStepsPerFlow { get; set; } = DefaultMaxStepsPerFlow;

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxFlows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxSteps);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStepsPerFlow);
    }
}

/// <summary>Normalized routing hop recorded in a message flow baseline.</summary>
public enum MessageFlowHopKind
{
    Published,
    RuleMatched,
    Forwarded,
    DeadLetterForwarded,
    Enqueued,
    Scheduled,
}

/// <summary>Terminal or observed lifecycle outcome of one routed message copy.</summary>
public enum MessageFlowOutcomeKind
{
    Published,
    Enqueued,
    Scheduled,
    Activated,
    Received,
    ReceivedAndDeleted,
    Abandoned,
    Deferred,
    Completed,
    Expired,
    DeadLettered,
    Cancelled,
    Removed,
}

/// <summary>
/// One normalized routing hop in a recorded message path. Generated identifiers, sequence numbers,
/// timestamps, and message payloads are intentionally excluded.
/// </summary>
public sealed record MessageFlowHop(
    MessageFlowHopKind Kind,
    string? SourceEntity,
    string? TargetEntity,
    string? Topic = null,
    string? Subscription = null,
    string? RuleName = null,
    string? Action = null,
    string? Reason = null)
{
    public override string ToString()
    {
        string route = SourceEntity is null
            ? TargetEntity ?? "<unknown>"
            : TargetEntity is null
                ? SourceEntity
                : $"{SourceEntity} -> {TargetEntity}";
        var details = new List<string>(3);
        if (RuleName is not null)
        {
            details.Add($"rule='{RuleName}'");
        }

        if (Action is not null)
        {
            details.Add($"action='{Action}'");
        }

        if (Reason is not null)
        {
            details.Add($"reason='{Reason}'");
        }

        return details.Count == 0
            ? $"{Kind}({route})"
            : $"{Kind}({route}, {string.Join(", ", details)})";
    }
}

/// <summary>Normalized routing path taken by one message delivery branch.</summary>
public sealed record MessageFlowPath(
    string? Subject,
    IReadOnlyList<MessageFlowHop> Hops)
{
    public bool Equals(MessageFlowPath? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null ||
            !string.Equals(Subject, other.Subject, StringComparison.Ordinal) ||
            Hops.Count != other.Hops.Count)
        {
            return false;
        }

        for (int index = 0; index < Hops.Count; index++)
        {
            if (!EqualityComparer<MessageFlowHop>.Default.Equals(Hops[index], other.Hops[index]))
            {
                return false;
            }
        }

        return true;
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Subject, StringComparer.Ordinal);
        hash.Add(Hops.Count);
        foreach (MessageFlowHop hop in Hops)
        {
            hash.Add(hop);
        }

        return hash.ToHashCode();
    }

    public override string ToString()
    {
        string prefix = Subject is null ? string.Empty : $"[{Subject}] ";
        string hops = Hops.Count == 0 ? "<no routing hops>" : string.Join(" -> ", Hops);
        return $"{prefix}{hops}";
    }
}

/// <summary>Normalized terminal outcome observed at the end of a routed branch.</summary>
public sealed record MessageFlowOutcome(
    MessageFlowOutcomeKind Kind,
    string? Entity,
    string? Reason = null)
{
    public override string ToString()
    {
        string target = Entity is null ? string.Empty : $" on {Entity}";
        string reason = Reason is null ? string.Empty : $" ({Reason})";
        return $"{Kind}{reason}{target}";
    }
}

/// <summary>Aggregated count of message deliveries matching one routing path and terminal outcome.</summary>
public sealed record MessageFlowPathOutcome(
    MessageFlowPath Path,
    MessageFlowOutcome Outcome,
    int Count)
{
    public override string ToString() => $"{Path} => {Outcome} (x{Count.ToString(CultureInfo.InvariantCulture)})";
}

/// <summary>
/// Opt-in, versioned, metadata-only summary of recorded routing paths, counts, and terminal outcomes.
/// Generated identifiers, timestamps, independent branch ordering, and payloads are excluded.
/// </summary>
public sealed record MessageFlowBaseline(
    int SchemaVersion,
    bool IsComplete,
    bool IsTruncated,
    bool PayloadsIncluded,
    int FlowCount,
    int StepCount,
    int DroppedFlowCount,
    int DroppedStepCount,
    IReadOnlyList<string> IncompleteReasons,
    IReadOnlyList<MessageFlowPathOutcome> Entries)
{
    public const int CurrentSchemaVersion = 1;
    public const int MaxJsonBytes = 2 * 1024 * 1024;

    public bool Equals(MessageFlowBaseline? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null ||
            SchemaVersion != other.SchemaVersion ||
            IsComplete != other.IsComplete ||
            IsTruncated != other.IsTruncated ||
            PayloadsIncluded != other.PayloadsIncluded ||
            FlowCount != other.FlowCount ||
            StepCount != other.StepCount ||
            DroppedFlowCount != other.DroppedFlowCount ||
            DroppedStepCount != other.DroppedStepCount ||
            IncompleteReasons.Count != other.IncompleteReasons.Count ||
            Entries.Count != other.Entries.Count)
        {
            return false;
        }

        for (int index = 0; index < IncompleteReasons.Count; index++)
        {
            if (!string.Equals(IncompleteReasons[index], other.IncompleteReasons[index], StringComparison.Ordinal))
            {
                return false;
            }
        }

        for (int index = 0; index < Entries.Count; index++)
        {
            if (!EqualityComparer<MessageFlowPathOutcome>.Default.Equals(Entries[index], other.Entries[index]))
            {
                return false;
            }
        }

        return true;
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(SchemaVersion);
        hash.Add(IsComplete);
        hash.Add(IsTruncated);
        hash.Add(PayloadsIncluded);
        hash.Add(FlowCount);
        hash.Add(StepCount);
        hash.Add(DroppedFlowCount);
        hash.Add(DroppedStepCount);
        hash.Add(IncompleteReasons.Count);
        foreach (string reason in IncompleteReasons)
        {
            hash.Add(reason, StringComparer.Ordinal);
        }

        hash.Add(Entries.Count);
        foreach (MessageFlowPathOutcome entry in Entries)
        {
            hash.Add(entry);
        }

        return hash.ToHashCode();
    }

    /// <summary>Compares this baseline (as expected) against <paramref name="actual"/>.</summary>
    public MessageFlowComparisonResult CompareTo(
        MessageFlowBaseline actual,
        MessageFlowComparisonOptions? options = null) =>
        MessageFlowComparer.Compare(this, actual, options);

    /// <summary>Asserts that <paramref name="actual"/> matches this baseline, throwing on any mismatch or incomplete recording.</summary>
    public void AssertMatches(
        MessageFlowBaseline actual,
        MessageFlowComparisonOptions? options = null) =>
        MessageFlowComparer.Compare(this, actual, options).ThrowIfMismatch();

    /// <summary>Serializes this baseline to deterministic, versioned JSON.</summary>
    public string ToJson(bool indented = true)
    {
        byte[] bytes = SerializeToUtf8Bytes(indented);
        return Encoding.UTF8.GetString(bytes);
    }

    /// <summary>Writes this baseline as deterministic, versioned UTF-8 JSON to <paramref name="destination"/>.</summary>
    public void WriteTo(Stream destination, bool indented = true)
    {
        ArgumentNullException.ThrowIfNull(destination);
        byte[] bytes = SerializeToUtf8Bytes(indented);
        destination.Write(bytes, 0, bytes.Length);
    }

    /// <summary>Writes this baseline as versioned UTF-8 JSON to <paramref name="path"/>.</summary>
    public async Task SaveAsync(string path, bool indented = true, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        byte[] bytes = SerializeToUtf8Bytes(indented);
        string? directory = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        await File.WriteAllBytesAsync(path, bytes, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Parses and validates a versioned message flow baseline from JSON.</summary>
    public static MessageFlowBaseline FromJson(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        int byteCount = Encoding.UTF8.GetByteCount(json);
        if (byteCount > MaxJsonBytes)
        {
            throw new InvalidDataException(
                $"Message flow baseline JSON exceeds the maximum allowed size of {MaxJsonBytes.ToString(CultureInfo.InvariantCulture)} bytes.");
        }

        byte[] utf8 = Encoding.UTF8.GetBytes(json);
        return DeserializeUtf8(utf8);
    }

    /// <summary>Reads and validates a versioned message flow baseline from <paramref name="source"/>.</summary>
    public static MessageFlowBaseline ReadFrom(Stream source)
    {
        ArgumentNullException.ThrowIfNull(source);
        using var buffer = new MemoryStream();
        byte[] chunk = new byte[16 * 1024];
        int total = 0;
        while (true)
        {
            int read = source.Read(chunk, 0, chunk.Length);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > MaxJsonBytes)
            {
                throw new InvalidDataException(
                    $"Message flow baseline JSON exceeds the maximum allowed size of {MaxJsonBytes.ToString(CultureInfo.InvariantCulture)} bytes.");
            }

            buffer.Write(chunk, 0, read);
        }

        return DeserializeUtf8(buffer.GetBuffer().AsSpan(0, (int)buffer.Length));
    }

    /// <summary>Loads and validates a versioned message flow baseline from a JSON file.</summary>
    public static async Task<MessageFlowBaseline> LoadAsync(string path, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        await using var stream = new FileStream(
            path,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 16 * 1024,
            useAsync: true);
        using var buffer = new MemoryStream();
        byte[] chunk = new byte[16 * 1024];
        int total = 0;
        while (true)
        {
            int read = await stream.ReadAsync(chunk, cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > MaxJsonBytes)
            {
                throw new InvalidDataException(
                    $"Message flow baseline JSON exceeds the maximum allowed size of {MaxJsonBytes.ToString(CultureInfo.InvariantCulture)} bytes.");
            }

            buffer.Write(chunk, 0, read);
        }

        return DeserializeUtf8(buffer.GetBuffer().AsSpan(0, (int)buffer.Length));
    }

    private byte[] SerializeToUtf8Bytes(bool indented)
    {
        var dto = new MessageFlowBaselineDto
        {
            SchemaVersion = SchemaVersion,
            Complete = IsComplete,
            Truncated = IsTruncated,
            PayloadsIncluded = PayloadsIncluded,
            FlowCount = FlowCount,
            StepCount = StepCount,
            DroppedFlowCount = DroppedFlowCount,
            DroppedStepCount = DroppedStepCount,
            IncompleteReasons = [.. IncompleteReasons],
            Entries = [.. Entries.Select(entry => new MessageFlowPathOutcomeDto
            {
                Path = new MessageFlowPathDto
                {
                    Subject = entry.Path.Subject,
                    Hops = [.. entry.Path.Hops.Select(hop => new MessageFlowHopDto
                    {
                        Kind = hop.Kind.ToString(),
                        SourceEntity = hop.SourceEntity,
                        TargetEntity = hop.TargetEntity,
                        Topic = hop.Topic,
                        Subscription = hop.Subscription,
                        RuleName = hop.RuleName,
                        Action = hop.Action,
                        Reason = hop.Reason,
                    })],
                },
                Outcome = new MessageFlowOutcomeDto
                {
                    Kind = entry.Outcome.Kind.ToString(),
                    Entity = entry.Outcome.Entity,
                    Reason = entry.Outcome.Reason,
                },
                Count = entry.Count,
            })],
        };

        var buffer = new ArrayBufferWriter<byte>(1024);
        using (var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = indented }))
        {
            JsonSerializer.Serialize(writer, dto, MessageFlowBaselineJsonContext.Default.MessageFlowBaselineDto);
        }

        if (buffer.WrittenCount > MaxJsonBytes)
        {
            throw new InvalidDataException(
                $"Serialized message flow baseline exceeds the maximum allowed size of {MaxJsonBytes.ToString(CultureInfo.InvariantCulture)} bytes.");
        }

        return buffer.WrittenSpan.ToArray();
    }

    private static MessageFlowBaseline DeserializeUtf8(ReadOnlySpan<byte> utf8)
    {
        MessageFlowBaselineDto? dto;
        try
        {
            dto = JsonSerializer.Deserialize(utf8, MessageFlowBaselineJsonContext.Default.MessageFlowBaselineDto);
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException($"Invalid message flow baseline JSON: {ex.Message}", ex);
        }

        if (dto is null)
        {
            throw new InvalidDataException("Message flow baseline JSON cannot be null.");
        }

        if (dto.SchemaVersion is not { } version)
        {
            throw new InvalidDataException("Message flow baseline JSON is missing required field 'schemaVersion'.");
        }

        if (version != CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"Unsupported message flow baseline schema version {version.ToString(CultureInfo.InvariantCulture)}. " +
                $"Supported version is {CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture)}.");
        }

        bool complete = dto.Complete ?? throw new InvalidDataException("Message flow baseline JSON is missing required field 'complete'.");
        bool truncated = dto.Truncated ?? throw new InvalidDataException("Message flow baseline JSON is missing required field 'truncated'.");
        bool payloadsIncluded = dto.PayloadsIncluded ?? throw new InvalidDataException("Message flow baseline JSON is missing required field 'payloadsIncluded'.");
        if (payloadsIncluded)
        {
            throw new InvalidDataException("Message flow baseline schema version 1 does not support embedded message payloads.");
        }

        int flowCount = RequireNonNegative(dto.FlowCount, "flowCount");
        int stepCount = RequireNonNegative(dto.StepCount, "stepCount");
        int droppedFlowCount = RequireNonNegative(dto.DroppedFlowCount, "droppedFlowCount");
        int droppedStepCount = RequireNonNegative(dto.DroppedStepCount, "droppedStepCount");

        if (dto.IncompleteReasons is null)
        {
            throw new InvalidDataException("Message flow baseline JSON is missing required field 'incompleteReasons'.");
        }

        var reasons = new List<string>(dto.IncompleteReasons.Count);
        foreach (string? reason in dto.IncompleteReasons)
        {
            if (string.IsNullOrWhiteSpace(reason))
            {
                throw new InvalidDataException("Message flow baseline 'incompleteReasons' entries must be non-empty strings.");
            }

            reasons.Add(reason);
        }

        if (complete && (truncated || droppedFlowCount > 0 || droppedStepCount > 0 || reasons.Count > 0))
        {
            throw new InvalidDataException(
                "Message flow baseline JSON is inconsistent: 'complete' cannot be true when truncated, dropped counts, or incompleteReasons are present.");
        }

        if (dto.Entries is null)
        {
            throw new InvalidDataException("Message flow baseline JSON is missing required field 'entries'.");
        }

        var aggregated = new Dictionary<(MessageFlowPath Path, MessageFlowOutcome Outcome), int>();
        foreach (MessageFlowPathOutcomeDto? entryDto in dto.Entries)
        {
            if (entryDto is null)
            {
                throw new InvalidDataException("Message flow baseline 'entries' cannot contain null elements.");
            }

            if (entryDto.Count is not { } count || count <= 0)
            {
                throw new InvalidDataException("Message flow baseline entry 'count' must be a positive integer.");
            }

            if (entryDto.Path is null || entryDto.Path.Hops is null)
            {
                throw new InvalidDataException("Message flow baseline entry is missing required 'path.hops'.");
            }

            var hops = new MessageFlowHop[entryDto.Path.Hops.Count];
            for (int index = 0; index < hops.Length; index++)
            {
                MessageFlowHopDto hopDto = entryDto.Path.Hops[index]
                    ?? throw new InvalidDataException("Message flow baseline 'hops' cannot contain null elements.");

                MessageFlowHopKind hopKind = ParseEnum<MessageFlowHopKind>(hopDto.Kind, "hop.kind");
                hops[index] = new MessageFlowHop(
                    hopKind,
                    hopDto.SourceEntity,
                    hopDto.TargetEntity,
                    hopDto.Topic,
                    hopDto.Subscription,
                    hopDto.RuleName,
                    hopDto.Action,
                    hopDto.Reason);
            }

            if (entryDto.Outcome is null)
            {
                throw new InvalidDataException("Message flow baseline entry is missing required 'outcome'.");
            }

            MessageFlowOutcomeKind outcomeKind = ParseEnum<MessageFlowOutcomeKind>(entryDto.Outcome.Kind, "outcome.kind");
            var path = new MessageFlowPath(entryDto.Path.Subject, Array.AsReadOnly(hops));
            var outcome = new MessageFlowOutcome(outcomeKind, entryDto.Outcome.Entity, entryDto.Outcome.Reason);
            (MessageFlowPath, MessageFlowOutcome) key = (path, outcome);
            aggregated[key] = aggregated.TryGetValue(key, out int existing)
                ? checked(existing + count)
                : count;
        }

        var entries = new List<MessageFlowPathOutcome>(aggregated.Count);
        foreach (KeyValuePair<(MessageFlowPath Path, MessageFlowOutcome Outcome), int> pair in aggregated)
        {
            entries.Add(new MessageFlowPathOutcome(pair.Key.Path, pair.Key.Outcome, pair.Value));
        }

        entries.Sort(MessageFlowCanonicalComparers.PathOutcome);

        return new MessageFlowBaseline(
            version,
            complete,
            truncated,
            payloadsIncluded,
            flowCount,
            stepCount,
            droppedFlowCount,
            droppedStepCount,
            Array.AsReadOnly(reasons.ToArray()),
            Array.AsReadOnly(entries.ToArray()));
    }

    private static int RequireNonNegative(int? value, string fieldName)
    {
        if (value is not { } number || number < 0)
        {
            throw new InvalidDataException(
                $"Message flow baseline JSON field '{fieldName}' must be a non-negative integer.");
        }

        return number;
    }

    private static TEnum ParseEnum<TEnum>(string? value, string fieldName)
        where TEnum : struct, Enum
    {
        if (string.IsNullOrWhiteSpace(value) ||
            !Enum.TryParse(value, ignoreCase: false, out TEnum parsed) ||
            !Enum.IsDefined(parsed))
        {
            throw new InvalidDataException(
                $"Message flow baseline JSON field '{fieldName}' has unsupported value '{value ?? "<null>"}'.");
        }

        return parsed;
    }
}

/// <summary>
/// Bounded, opt-in recording scope attached to one <see cref="ServiceBusLiteHost"/>.
/// Call <see cref="Stop"/> to finalize recording and build a <see cref="MessageFlowBaseline"/>.
/// </summary>
public sealed partial class MessageFlowRecordingScope : IDisposable, BrokerFlowTracker.IMessageFlowSink
{
    private const int MaxTrackedDroppedFlowIds = 1_024;

    private readonly Lock _sync = new();
    private readonly int _maxFlows;
    private readonly int _maxSteps;
    private readonly int _maxStepsPerFlow;
    private readonly Dictionary<Guid, FlowCapture> _flows = [];
    private readonly List<Guid> _flowOrder = [];
    private readonly HashSet<Guid> _droppedFlowIds = [];
    private readonly List<string> _incompleteReasons = [];
    private readonly IDisposable _registration;

    private bool _active = true;
    private bool _stoppedCleanly;
    private bool _truncated;
    private int _recordedStepCount;
    private int _droppedFlowCount;
    private int _droppedStepCount;
    private MessageFlowBaseline? _finalizedBaseline;

    internal MessageFlowRecordingScope(BrokerFlowTracker tracker, MessageFlowRecordingOptions options)
    {
        ArgumentNullException.ThrowIfNull(tracker);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _maxFlows = options.MaxFlows;
        _maxSteps = options.MaxSteps;
        _maxStepsPerFlow = options.MaxStepsPerFlow;
        _registration = tracker.RegisterSink(this);
    }

    /// <summary>Whether the scope is still actively capturing flow steps.</summary>
    public bool IsActive
    {
        get
        {
            lock (_sync)
            {
                return _active;
            }
        }
    }

    /// <summary>Whether the recording stopped cleanly without truncation or invalidation.</summary>
    public bool IsComplete
    {
        get
        {
            lock (_sync)
            {
                return _stoppedCleanly && !_truncated && _incompleteReasons.Count == 0;
            }
        }
    }

    /// <summary>Whether recording hit one of the configured flow or step bounds.</summary>
    public bool IsTruncated
    {
        get
        {
            lock (_sync)
            {
                return _truncated;
            }
        }
    }

    public int RecordedFlowCount
    {
        get
        {
            lock (_sync)
            {
                return _flows.Count;
            }
        }
    }

    public int RecordedStepCount
    {
        get
        {
            lock (_sync)
            {
                return _recordedStepCount;
            }
        }
    }

    public int DroppedFlowCount
    {
        get
        {
            lock (_sync)
            {
                return _droppedFlowCount;
            }
        }
    }

    public int DroppedStepCount
    {
        get
        {
            lock (_sync)
            {
                return _droppedStepCount;
            }
        }
    }

    public IReadOnlyList<string> IncompleteReasons
    {
        get
        {
            lock (_sync)
            {
                return Array.AsReadOnly(_incompleteReasons.ToArray());
            }
        }
    }

    /// <summary>
    /// Stops recording, detaches from the host flow tracker, and returns the finalized
    /// <see cref="MessageFlowBaseline"/>. Subsequent calls return the same finalized baseline.
    /// </summary>
    public MessageFlowBaseline Stop()
    {
        _registration.Dispose();
        lock (_sync)
        {
            if (_finalizedBaseline is { } finalized)
            {
                return finalized;
            }

            if (_active)
            {
                _active = false;
                _stoppedCleanly = true;
            }

            _finalizedBaseline = BuildBaselineLocked(extraReason: null);
            return _finalizedBaseline;
        }
    }

    /// <summary>
    /// Captures a point-in-time baseline without stopping an active recording.
    /// A snapshot captured while recording is still active is marked incomplete and will fail comparison.
    /// </summary>
    public MessageFlowBaseline Snapshot()
    {
        lock (_sync)
        {
            if (_finalizedBaseline is { } finalized)
            {
                return finalized;
            }

            string? activeReason = _active
                ? "Recording was still active when captured; call Stop() before comparing."
                : null;
            return BuildBaselineLocked(activeReason);
        }
    }

    public void Dispose()
    {
        _registration.Dispose();
        lock (_sync)
        {
            if (!_active)
            {
                return;
            }

            _active = false;
            AddReasonLocked("Recording scope was disposed before Stop() was called.");
            _finalizedBaseline = BuildBaselineLocked(extraReason: null);
        }
    }

    void BrokerFlowTracker.IMessageFlowSink.OnStep(BrokerFlowTracker.FlowStep step)
    {
        lock (_sync)
        {
            if (!_active)
            {
                return;
            }

            if (!_flows.TryGetValue(step.FlowId, out FlowCapture? flow))
            {
                if (_flows.Count >= _maxFlows)
                {
                    _truncated = true;
                    _droppedStepCount++;
                    if (_droppedFlowIds.Count < MaxTrackedDroppedFlowIds)
                    {
                        if (_droppedFlowIds.Add(step.FlowId))
                        {
                            _droppedFlowCount++;
                        }
                    }
                    else
                    {
                        _droppedFlowCount++;
                    }

                    AddReasonLocked(
                        $"Recording exceeded MaxFlows ({_maxFlows.ToString(CultureInfo.InvariantCulture)}).");
                    return;
                }

                flow = new FlowCapture();
                _flows.Add(step.FlowId, flow);
                _flowOrder.Add(step.FlowId);
            }

            if (_recordedStepCount >= _maxSteps)
            {
                _truncated = true;
                _droppedStepCount++;
                AddReasonLocked(
                    $"Recording exceeded MaxSteps ({_maxSteps.ToString(CultureInfo.InvariantCulture)}).");
                return;
            }

            if (flow.Steps.Count >= _maxStepsPerFlow)
            {
                _truncated = true;
                _droppedStepCount++;
                AddReasonLocked(
                    $"Recording exceeded MaxStepsPerFlow ({_maxStepsPerFlow.ToString(CultureInfo.InvariantCulture)}).");
                return;
            }

            flow.Steps.Add(step);
            _recordedStepCount++;
        }
    }

    void BrokerFlowTracker.IMessageFlowSink.OnInvalidated(string reason)
    {
        lock (_sync)
        {
            if (!_active)
            {
                return;
            }

            _active = false;
            AddReasonLocked(reason);
        }
    }

    private void AddReasonLocked(string reason)
    {
        if (!_incompleteReasons.Contains(reason, StringComparer.Ordinal))
        {
            _incompleteReasons.Add(reason);
        }
    }

    private MessageFlowBaseline BuildBaselineLocked(string? extraReason)
    {
        var reasons = new List<string>(_incompleteReasons.Count + (extraReason is null ? 0 : 1));
        reasons.AddRange(_incompleteReasons);
        if (extraReason is not null && !reasons.Contains(extraReason, StringComparer.Ordinal))
        {
            reasons.Add(extraReason);
        }

        bool complete = _stoppedCleanly && !_truncated && reasons.Count == 0;
        var aggregated = new Dictionary<(MessageFlowPath Path, MessageFlowOutcome Outcome), int>();

        foreach (Guid flowId in _flowOrder)
        {
            FlowCapture flow = _flows[flowId];
            foreach ((MessageFlowPath path, MessageFlowOutcome outcome) in BuildFlowBranches(flow.Steps))
            {
                (MessageFlowPath, MessageFlowOutcome) key = (path, outcome);
                aggregated[key] = aggregated.TryGetValue(key, out int count) ? count + 1 : 1;
            }
        }

        var entries = new List<MessageFlowPathOutcome>(aggregated.Count);
        foreach (KeyValuePair<(MessageFlowPath Path, MessageFlowOutcome Outcome), int> pair in aggregated)
        {
            entries.Add(new MessageFlowPathOutcome(pair.Key.Path, pair.Key.Outcome, pair.Value));
        }

        entries.Sort(MessageFlowCanonicalComparers.PathOutcome);

        return new MessageFlowBaseline(
            MessageFlowBaseline.CurrentSchemaVersion,
            complete,
            _truncated,
            PayloadsIncluded: false,
            _flows.Count,
            _recordedStepCount,
            _droppedFlowCount,
            _droppedStepCount,
            Array.AsReadOnly(reasons.ToArray()),
            Array.AsReadOnly(entries.ToArray()));
    }

    private static List<(MessageFlowPath Path, MessageFlowOutcome Outcome)> BuildFlowBranches(
        List<BrokerFlowTracker.FlowStep> steps)
    {
        var results = new List<(MessageFlowPath Path, MessageFlowOutcome Outcome)>();
        if (steps.Count == 0)
        {
            return results;
        }

        var branches = new Dictionary<Guid, BranchNode>();
        var branchOrder = new List<Guid>();
        string? rootSubject = null;

        foreach (BrokerFlowTracker.FlowStep step in steps)
        {
            if (rootSubject is null && step.Subject is { Length: > 0 } subject)
            {
                rootSubject = subject;
            }

            Guid branchId = step.BranchId ?? step.FlowId;
            if (!branches.TryGetValue(branchId, out BranchNode? node))
            {
                node = new BranchNode(branchId);
                branches.Add(branchId, node);
                branchOrder.Add(branchId);
            }

            if (step.ParentBranchId is { } parentId && parentId != branchId && node.ParentBranchId is null)
            {
                node.ParentBranchId = parentId;
            }

            node.Steps.Add(step);
        }

        var hasChildren = new HashSet<Guid>();
        foreach (BranchNode node in branches.Values)
        {
            if (node.ParentBranchId is { } parentId && branches.ContainsKey(parentId))
            {
                hasChildren.Add(parentId);
            }
        }

        foreach (Guid branchId in branchOrder)
        {
            if (hasChildren.Contains(branchId))
            {
                continue;
            }

            BranchNode leaf = branches[branchId];
            var chain = new List<BranchNode>();
            var visited = new HashSet<Guid>();
            BranchNode? cursor = leaf;
            while (cursor is not null && visited.Add(cursor.BranchId))
            {
                chain.Add(cursor);
                cursor = cursor.ParentBranchId is { } parentId && branches.TryGetValue(parentId, out BranchNode? parent)
                    ? parent
                    : null;
            }

            chain.Reverse();
            if (SummarizeChain(chain, rootSubject) is { } summarized)
            {
                results.Add(summarized);
            }
        }

        return results;
    }

    private static (MessageFlowPath Path, MessageFlowOutcome Outcome)? SummarizeChain(
        List<BranchNode> chain,
        string? fallbackSubject)
    {
        var hops = new List<MessageFlowHop>();
        string? subject = null;
        string? currentEntity = null;
        MessageFlowOutcomeKind? outcomeKind = null;
        string? outcomeEntity = null;
        string? outcomeReason = null;
        string? lastDeadLetterReason = null;

        for (int chainIndex = 0; chainIndex < chain.Count; chainIndex++)
        {
            bool isLeaf = chainIndex == chain.Count - 1;
            BranchNode node = chain[chainIndex];
            foreach (BrokerFlowTracker.FlowStep step in node.Steps)
            {
                if (subject is null && step.Subject is { Length: > 0 } stepSubject)
                {
                    subject = stepSubject;
                }

                switch (step.Kind)
                {
                    case BrokerStepKind.Published:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.Published,
                            SourceEntity: null,
                            TargetEntity: step.TargetEntity,
                            Topic: step.Topic));
                        currentEntity ??= step.TargetEntity;
                        if (isLeaf && outcomeKind is null)
                        {
                            outcomeKind = MessageFlowOutcomeKind.Published;
                            outcomeEntity = step.TargetEntity;
                        }
                        break;

                    case BrokerStepKind.RuleMatched:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.RuleMatched,
                            SourceEntity: step.SourceEntity,
                            TargetEntity: step.TargetEntity,
                            Topic: step.Topic,
                            Subscription: step.Subscription,
                            RuleName: step.RuleName,
                            Action: step.Action));
                        currentEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.Forwarded:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.Forwarded,
                            SourceEntity: step.SourceEntity,
                            TargetEntity: step.TargetEntity,
                            Topic: step.Topic));
                        currentEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.DeadLetterForwarded:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.DeadLetterForwarded,
                            SourceEntity: step.SourceEntity,
                            TargetEntity: step.TargetEntity,
                            Topic: step.Topic,
                            Reason: step.Reason));
                        currentEntity = step.TargetEntity;
                        lastDeadLetterReason = step.Reason ?? lastDeadLetterReason;
                        break;

                    case BrokerStepKind.Enqueued:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.Enqueued,
                            SourceEntity: null,
                            TargetEntity: step.TargetEntity));
                        currentEntity = step.TargetEntity;
                        if (isLeaf)
                        {
                            outcomeKind = MessageFlowOutcomeKind.Enqueued;
                            outcomeEntity = step.TargetEntity;
                            outcomeReason = null;
                        }
                        break;

                    case BrokerStepKind.Scheduled:
                        hops.Add(new MessageFlowHop(
                            MessageFlowHopKind.Scheduled,
                            SourceEntity: null,
                            TargetEntity: step.TargetEntity));
                        currentEntity = step.TargetEntity;
                        if (isLeaf)
                        {
                            outcomeKind = MessageFlowOutcomeKind.Scheduled;
                            outcomeEntity = step.TargetEntity;
                            outcomeReason = null;
                        }
                        break;

                    case BrokerStepKind.Activated when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Activated;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = null;
                        break;

                    case BrokerStepKind.Received when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                    case BrokerStepKind.DeferredRetrieved when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Received;
                        outcomeEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.LockRenewed:
                        // Lock renewals are timing-dependent and ignored in structural comparisons.
                        break;

                    case BrokerStepKind.LockExpired when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Enqueued;
                        outcomeEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.Abandoned when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Abandoned;
                        outcomeEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.Deferred when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Deferred;
                        outcomeEntity = step.TargetEntity;
                        break;

                    case BrokerStepKind.Completed when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Completed;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = IsDeadLetterEntity(step.TargetEntity)
                            ? (step.Reason ?? lastDeadLetterReason)
                            : null;
                        break;

                    case BrokerStepKind.ReceivedAndDeleted when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.ReceivedAndDeleted;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = IsDeadLetterEntity(step.TargetEntity)
                            ? (step.Reason ?? lastDeadLetterReason)
                            : null;
                        break;

                    case BrokerStepKind.DeadLettered when isLeaf:
                        currentEntity = step.TargetEntity;
                        lastDeadLetterReason = step.Reason ?? lastDeadLetterReason;
                        outcomeKind = MessageFlowOutcomeKind.DeadLettered;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = lastDeadLetterReason;
                        break;

                    case BrokerStepKind.Expired when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Expired;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = step.Reason;
                        break;

                    case BrokerStepKind.Cancelled when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Cancelled;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = null;
                        break;

                    case BrokerStepKind.Removed when isLeaf && MatchesCurrentEntity(step, ref currentEntity):
                        outcomeKind = MessageFlowOutcomeKind.Removed;
                        outcomeEntity = step.TargetEntity;
                        outcomeReason = null;
                        break;
                }
            }
        }

        if (outcomeKind is not { } resolvedOutcome)
        {
            if (hops.Count == 0)
            {
                return null;
            }

            resolvedOutcome = MessageFlowOutcomeKind.Published;
            outcomeEntity = currentEntity;
        }

        return (
            new MessageFlowPath(subject ?? fallbackSubject, Array.AsReadOnly(hops.ToArray())),
            new MessageFlowOutcome(resolvedOutcome, outcomeEntity, outcomeReason));
    }

    private static bool MatchesCurrentEntity(BrokerFlowTracker.FlowStep step, ref string? currentEntity)
    {
        if (currentEntity is null)
        {
            currentEntity = step.TargetEntity;
            return true;
        }

        return string.Equals(step.TargetEntity, currentEntity, StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsDeadLetterEntity(string? entityPath) =>
        entityPath is not null &&
        entityPath.EndsWith("/$deadletterqueue", StringComparison.OrdinalIgnoreCase);

    private sealed class FlowCapture
    {
        public List<BrokerFlowTracker.FlowStep> Steps { get; } = [];
    }

    private sealed class BranchNode(Guid branchId)
    {
        public Guid BranchId { get; } = branchId;
        public Guid? ParentBranchId { get; set; }
        public List<BrokerFlowTracker.FlowStep> Steps { get; } = [];
    }
}

internal static class MessageFlowCanonicalComparers
{
    public static IComparer<MessageFlowHop> Hop { get; } = new HopComparer();
    public static IComparer<MessageFlowPath> Path { get; } = new PathComparer();
    public static IComparer<MessageFlowOutcome> Outcome { get; } = new OutcomeComparer();
    public static IComparer<MessageFlowPathOutcome> PathOutcome { get; } = new PathOutcomeComparer();

    private static int CompareStrings(string? left, string? right) =>
        string.Compare(left, right, StringComparison.Ordinal);

    private sealed class HopComparer : IComparer<MessageFlowHop>
    {
        public int Compare(MessageFlowHop? x, MessageFlowHop? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            int cmp = x.Kind.CompareTo(y.Kind);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.SourceEntity, y.SourceEntity);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.TargetEntity, y.TargetEntity);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.Topic, y.Topic);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.Subscription, y.Subscription);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.RuleName, y.RuleName);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.Action, y.Action);
            if (cmp != 0)
            {
                return cmp;
            }

            return CompareStrings(x.Reason, y.Reason);
        }
    }

    private sealed class PathComparer : IComparer<MessageFlowPath>
    {
        public int Compare(MessageFlowPath? x, MessageFlowPath? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            int cmp = CompareStrings(x.Subject, y.Subject);
            if (cmp != 0)
            {
                return cmp;
            }

            int shared = Math.Min(x.Hops.Count, y.Hops.Count);
            for (int index = 0; index < shared; index++)
            {
                cmp = Hop.Compare(x.Hops[index], y.Hops[index]);
                if (cmp != 0)
                {
                    return cmp;
                }
            }

            return x.Hops.Count.CompareTo(y.Hops.Count);
        }
    }

    private sealed class OutcomeComparer : IComparer<MessageFlowOutcome>
    {
        public int Compare(MessageFlowOutcome? x, MessageFlowOutcome? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            int cmp = x.Kind.CompareTo(y.Kind);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStrings(x.Entity, y.Entity);
            if (cmp != 0)
            {
                return cmp;
            }

            return CompareStrings(x.Reason, y.Reason);
        }
    }

    private sealed class PathOutcomeComparer : IComparer<MessageFlowPathOutcome>
    {
        public int Compare(MessageFlowPathOutcome? x, MessageFlowPathOutcome? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            int cmp = Path.Compare(x.Path, y.Path);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = Outcome.Compare(x.Outcome, y.Outcome);
            if (cmp != 0)
            {
                return cmp;
            }

            return x.Count.CompareTo(y.Count);
        }
    }
}

internal sealed class MessageFlowBaselineDto
{
    public int? SchemaVersion { get; set; }
    public bool? Complete { get; set; }
    public bool? Truncated { get; set; }
    public bool? PayloadsIncluded { get; set; }
    public int? FlowCount { get; set; }
    public int? StepCount { get; set; }
    public int? DroppedFlowCount { get; set; }
    public int? DroppedStepCount { get; set; }
    public List<string?>? IncompleteReasons { get; set; }
    public List<MessageFlowPathOutcomeDto?>? Entries { get; set; }
}

internal sealed class MessageFlowPathOutcomeDto
{
    public MessageFlowPathDto? Path { get; set; }
    public MessageFlowOutcomeDto? Outcome { get; set; }
    public int? Count { get; set; }
}

internal sealed class MessageFlowPathDto
{
    public string? Subject { get; set; }
    public List<MessageFlowHopDto?>? Hops { get; set; }
}

internal sealed class MessageFlowHopDto
{
    public string? Kind { get; set; }
    public string? SourceEntity { get; set; }
    public string? TargetEntity { get; set; }
    public string? Topic { get; set; }
    public string? Subscription { get; set; }
    public string? RuleName { get; set; }
    public string? Action { get; set; }
    public string? Reason { get; set; }
}

internal sealed class MessageFlowOutcomeDto
{
    public string? Kind { get; set; }
    public string? Entity { get; set; }
    public string? Reason { get; set; }
}

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(MessageFlowBaselineDto))]
internal sealed partial class MessageFlowBaselineJsonContext : JsonSerializerContext;
