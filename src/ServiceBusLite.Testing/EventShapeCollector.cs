using System.Globalization;
using System.Text;
using System.Text.Json;

namespace ServiceBusLite.Testing;

/// <summary>
/// Explicit, opt-in local collector that extracts JSON field paths and observed value kinds from
/// synthetic messages for one selected topic/entity and event type. Never retains sample values or
/// raw message bodies.
/// </summary>
public sealed class EventShapeCollector
{
    private static readonly JsonDocumentOptions StrictJsonOptions = new()
    {
        AllowTrailingCommas = false,
        CommentHandling = JsonCommentHandling.Disallow,
        MaxDepth = EventShapeOptions.MaxSupportedDepth,
    };

    private readonly ValidatedEventShapeOptions _options;
    private readonly Lock _gate = new();
    private readonly Dictionary<EventJsonValueKind, int> _rootKindCounts = [];
    private readonly Dictionary<string, FieldAccumulator> _fields = [with(StringComparer.Ordinal)];

    private int _totalMatchedMessageCount;
    private int _ignoredMessageCount;
    private int _validSampleCount;
    private int _malformedSampleCount;
    private int _oversizedSampleCount;
    private int _skippedBySampleLimitCount;
    private int _depthTruncatedSampleCount;
    private int _omittedFieldObservationCount;
    private int _filteredFieldObservationCount;
    private bool _sampleLimitReached;
    private bool _fieldLimitReached;
    private bool _depthLimitReached;
    private bool _fieldPathLengthLimitReached;
    private bool _arrayElementLimitReached;

    public EventShapeCollector(EventShapeOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Validate();
    }

    public string EntityPath => _options.EntityPath;
    public string EventType => _options.EventType;

    /// <summary>
    /// Inspects one <see cref="InspectedMessage"/> if its extracted event type matches the
    /// configured <see cref="EventType"/>.
    /// </summary>
    public EventShapeObservationStatus Observe(InspectedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        string? observedEventType = _options.EventTypeSelector.Select(message);
        if (observedEventType is null ||
            !string.Equals(observedEventType, _options.EventType, _options.EventTypeComparison))
        {
            lock (_gate)
            {
                _ignoredMessageCount++;
            }

            return EventShapeObservationStatus.IgnoredEventTypeMismatch;
        }

        return ObserveMatchedPayload(message.Body.ToMemory());
    }

    /// <summary>Inspects a sequence of <see cref="InspectedMessage"/> snapshots.</summary>
    public void ObserveRange(IEnumerable<InspectedMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        foreach (InspectedMessage message in messages)
        {
            Observe(message);
        }
    }

    /// <summary>Inspects a synthetic UTF-8 JSON payload for the configured event type.</summary>
    public EventShapeObservationStatus ObserveJson(ReadOnlyMemory<byte> utf8Json) =>
        ObserveMatchedPayload(utf8Json);

    /// <summary>Inspects a synthetic JSON <see cref="BinaryData"/> payload for the configured event type.</summary>
    public EventShapeObservationStatus ObserveJson(BinaryData body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return ObserveMatchedPayload(body.ToMemory());
    }

    /// <summary>Inspects a synthetic JSON string payload for the configured event type.</summary>
    public EventShapeObservationStatus ObserveJson(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        return ObserveMatchedPayload(Encoding.UTF8.GetBytes(json));
    }

    /// <summary>Builds an immutable, value-free snapshot of the event shape observed so far.</summary>
    public EventShapeSummary BuildSummary()
    {
        lock (_gate)
        {
            var fields = new EventFieldShape[_fields.Count];
            int index = 0;
            foreach (KeyValuePair<string, FieldAccumulator> entry in _fields.OrderBy(
                static pair => pair.Key,
                StringComparer.Ordinal))
            {
                fields[index++] = entry.Value.ToFieldShape(entry.Key, _validSampleCount);
            }

            var truncation = new EventShapeTruncation(
                _sampleLimitReached,
                _fieldLimitReached,
                _depthLimitReached,
                _fieldPathLengthLimitReached,
                _arrayElementLimitReached,
                _oversizedSampleCount,
                _omittedFieldObservationCount,
                _filteredFieldObservationCount);

            return new EventShapeSummary(
                _options.EntityPath,
                _options.EventType,
                _totalMatchedMessageCount,
                _ignoredMessageCount,
                _validSampleCount,
                _malformedSampleCount,
                _oversizedSampleCount,
                _skippedBySampleLimitCount,
                _depthTruncatedSampleCount,
                _options.Allowlist is not null,
                truncation,
                EventShapeReadOnlyHelpers.FreezeKindCounts(_rootKindCounts),
                Array.AsReadOnly(fields));
        }
    }

    private EventShapeObservationStatus ObserveMatchedPayload(ReadOnlyMemory<byte> utf8Json)
    {
        lock (_gate)
        {
            _totalMatchedMessageCount++;
            int processedCount = _validSampleCount + _malformedSampleCount + _oversizedSampleCount;
            if (processedCount >= _options.MaxSamples)
            {
                _sampleLimitReached = true;
                _skippedBySampleLimitCount++;
                return EventShapeObservationStatus.SkippedSampleLimit;
            }

            if (utf8Json.Length > _options.MaxPayloadBytes)
            {
                _oversizedSampleCount++;
                return EventShapeObservationStatus.SkippedOversized;
            }
        }

        if (utf8Json.IsEmpty)
        {
            return RecordMalformedOrLimit();
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(utf8Json, StrictJsonOptions);
        }
        catch (JsonException)
        {
            // Never retain or propagate JsonException.Message, which may quote raw payload text.
            return RecordMalformedOrLimit();
        }

        using (document)
        {
            var sampleFields = new Dictionary<string, JsonKindFlags>(StringComparer.Ordinal);
            var walk = new SampleWalkState();
            EventJsonValueKind rootKind = MapKind(document.RootElement.ValueKind);
            WalkElement(document.RootElement, parentPath: null, depth: 0, sampleFields, ref walk);

            lock (_gate)
            {
                int processedCount = _validSampleCount + _malformedSampleCount + _oversizedSampleCount;
                if (processedCount >= _options.MaxSamples)
                {
                    _sampleLimitReached = true;
                    _skippedBySampleLimitCount++;
                    return EventShapeObservationStatus.SkippedSampleLimit;
                }

                _validSampleCount++;
                _rootKindCounts[rootKind] = _rootKindCounts.TryGetValue(rootKind, out int currentRoot)
                    ? currentRoot + 1
                    : 1;

                if (walk.DepthLimitReached)
                {
                    _depthLimitReached = true;
                    _depthTruncatedSampleCount++;
                }

                if (walk.FieldPathLengthLimitReached)
                {
                    _fieldPathLengthLimitReached = true;
                }

                if (walk.ArrayElementLimitReached)
                {
                    _arrayElementLimitReached = true;
                }

                _omittedFieldObservationCount += walk.OmittedFieldObservations;
                _filteredFieldObservationCount += walk.FilteredFieldObservations;

                foreach (KeyValuePair<string, JsonKindFlags> entry in sampleFields)
                {
                    if (!_fields.TryGetValue(entry.Key, out FieldAccumulator? accumulator))
                    {
                        if (_fields.Count >= _options.MaxDistinctFields)
                        {
                            _fieldLimitReached = true;
                            _omittedFieldObservationCount++;
                            continue;
                        }

                        accumulator = new FieldAccumulator();
                        _fields[entry.Key] = accumulator;
                    }

                    accumulator.RecordSample(entry.Value);
                }
            }
        }

        return EventShapeObservationStatus.Observed;
    }

    private EventShapeObservationStatus RecordMalformedOrLimit()
    {
        lock (_gate)
        {
            int processedCount = _validSampleCount + _malformedSampleCount + _oversizedSampleCount;
            if (processedCount >= _options.MaxSamples)
            {
                _sampleLimitReached = true;
                _skippedBySampleLimitCount++;
                return EventShapeObservationStatus.SkippedSampleLimit;
            }

            _malformedSampleCount++;
            return EventShapeObservationStatus.MalformedJson;
        }
    }

    private void WalkElement(
        JsonElement element,
        string? parentPath,
        int depth,
        Dictionary<string, JsonKindFlags> sampleFields,
        ref SampleWalkState state)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                if (depth >= _options.MaxDepth)
                {
                    using JsonElement.ObjectEnumerator probe = element.EnumerateObject();
                    if (probe.MoveNext())
                    {
                        state.DepthLimitReached = true;
                    }

                    return;
                }

                foreach (JsonProperty property in element.EnumerateObject())
                {
                    string path = FormatPropertyPath(parentPath, property.Name);
                    ProcessChild(property.Value, path, depth + 1, sampleFields, ref state);
                }

                break;

            case JsonValueKind.Array:
                if (depth >= _options.MaxDepth)
                {
                    if (element.GetArrayLength() > 0)
                    {
                        state.DepthLimitReached = true;
                    }

                    return;
                }

                string itemPath = FormatArrayElementPath(parentPath);
                int index = 0;
                foreach (JsonElement item in element.EnumerateArray())
                {
                    if (index >= _options.MaxArrayElementsPerArray)
                    {
                        state.ArrayElementLimitReached = true;
                        break;
                    }

                    ProcessChild(item, itemPath, depth + 1, sampleFields, ref state);
                    index++;
                }

                break;
        }
    }

    private void ProcessChild(
        JsonElement element,
        string path,
        int depth,
        Dictionary<string, JsonKindFlags> sampleFields,
        ref SampleWalkState state)
    {
        if (path.Length > _options.MaxFieldPathLength)
        {
            state.FieldPathLengthLimitReached = true;
            state.OmittedFieldObservations++;
            return;
        }

        FieldPathAllowlist? allowlist = _options.Allowlist;
        bool allowed = allowlist is null || allowlist.IsAllowed(path);
        if (allowed)
        {
            JsonKindFlags flag = ToFlag(MapKind(element.ValueKind));
            sampleFields[path] = sampleFields.TryGetValue(path, out JsonKindFlags existing)
                ? existing | flag
                : flag;
        }
        else
        {
            state.FilteredFieldObservations++;
        }

        if (element.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
        {
            if (allowlist is null || allowlist.ShouldDescendInto(path))
            {
                WalkElement(element, path, depth, sampleFields, ref state);
            }
        }
    }

    private static string FormatPropertyPath(string? parentPath, string propertyName)
    {
        if (IsSimplePropertyName(propertyName, isRoot: parentPath is null))
        {
            return parentPath is null ? propertyName : $"{parentPath}.{propertyName}";
        }

        string escaped = EscapePropertyName(propertyName);
        return parentPath is null ? $"[\"{escaped}\"]" : $"{parentPath}[\"{escaped}\"]";
    }

    private static string FormatArrayElementPath(string? parentPath) =>
        parentPath is null ? "$[]" : $"{parentPath}[]";

    private static bool IsSimplePropertyName(string name, bool isRoot)
    {
        if (name.Length == 0 || (isRoot && string.Equals(name, "$", StringComparison.Ordinal)))
        {
            return false;
        }

        foreach (char ch in name)
        {
            if (ch is '.' or '[' or ']' or '"' or '\\' || char.IsWhiteSpace(ch) || char.IsControl(ch))
            {
                return false;
            }
        }

        return true;
    }

    private static string EscapePropertyName(string name)
    {
        var builder = new StringBuilder(name.Length + 4);
        foreach (char ch in name)
        {
            switch (ch)
            {
                case '\\':
                    builder.Append(@"\\");
                    break;
                case '"':
                    builder.Append(@"\""");
                    break;
                default:
                    if (char.IsControl(ch))
                    {
                        builder.Append(CultureInfo.InvariantCulture, $"\\u{(int)ch:x4}");
                    }
                    else
                    {
                        builder.Append(ch);
                    }

                    break;
            }
        }

        return builder.ToString();
    }

    private static EventJsonValueKind MapKind(JsonValueKind kind) => kind switch
    {
        JsonValueKind.Null => EventJsonValueKind.Null,
        JsonValueKind.True or JsonValueKind.False => EventJsonValueKind.Boolean,
        JsonValueKind.Number => EventJsonValueKind.Number,
        JsonValueKind.String => EventJsonValueKind.String,
        JsonValueKind.Array => EventJsonValueKind.Array,
        JsonValueKind.Object => EventJsonValueKind.Object,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unsupported JSON value kind."),
    };

    private static JsonKindFlags ToFlag(EventJsonValueKind kind) => kind switch
    {
        EventJsonValueKind.Null => JsonKindFlags.Null,
        EventJsonValueKind.Boolean => JsonKindFlags.Boolean,
        EventJsonValueKind.Number => JsonKindFlags.Number,
        EventJsonValueKind.String => JsonKindFlags.String,
        EventJsonValueKind.Array => JsonKindFlags.Array,
        EventJsonValueKind.Object => JsonKindFlags.Object,
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    [Flags]
    private enum JsonKindFlags
    {
        None = 0,
        Null = 1 << 0,
        Boolean = 1 << 1,
        Number = 1 << 2,
        String = 1 << 3,
        Array = 1 << 4,
        Object = 1 << 5,
    }

    private struct SampleWalkState
    {
        public bool DepthLimitReached;
        public bool FieldPathLengthLimitReached;
        public bool ArrayElementLimitReached;
        public int OmittedFieldObservations;
        public int FilteredFieldObservations;
    }

    private sealed class FieldAccumulator
    {
        private int _presentSampleCount;
        private int _nullSampleCount;
        private int _nonNullSampleCount;
        private readonly Dictionary<EventJsonValueKind, int> _kindCounts = [];

        public void RecordSample(JsonKindFlags flags)
        {
            _presentSampleCount++;
            if ((flags & JsonKindFlags.Null) != 0)
            {
                _nullSampleCount++;
                Increment(EventJsonValueKind.Null);
            }

            if ((flags & ~JsonKindFlags.Null) != 0)
            {
                _nonNullSampleCount++;
            }

            if ((flags & JsonKindFlags.Boolean) != 0)
            {
                Increment(EventJsonValueKind.Boolean);
            }

            if ((flags & JsonKindFlags.Number) != 0)
            {
                Increment(EventJsonValueKind.Number);
            }

            if ((flags & JsonKindFlags.String) != 0)
            {
                Increment(EventJsonValueKind.String);
            }

            if ((flags & JsonKindFlags.Array) != 0)
            {
                Increment(EventJsonValueKind.Array);
            }

            if ((flags & JsonKindFlags.Object) != 0)
            {
                Increment(EventJsonValueKind.Object);
            }
        }

        public EventFieldShape ToFieldShape(string path, int totalValidSamples)
        {
            int missing = Math.Max(0, totalValidSamples - _presentSampleCount);
            return new EventFieldShape(
                path,
                _presentSampleCount,
                missing,
                _nullSampleCount,
                _nonNullSampleCount,
                EventShapeReadOnlyHelpers.FreezeKinds(_kindCounts.Keys),
                EventShapeReadOnlyHelpers.FreezeKindCounts(_kindCounts));
        }

        private void Increment(EventJsonValueKind kind) =>
            _kindCounts[kind] = _kindCounts.TryGetValue(kind, out int current) ? current + 1 : 1;
    }
}
