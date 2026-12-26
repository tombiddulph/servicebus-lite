using System.Globalization;
using System.Text;
using System.Text.Json;

namespace ServiceBusLite.Testing;

/// <summary>Compares two opt-in <see cref="EventShapeSummary"/> snapshots.</summary>
public static class EventShapeComparer
{
    /// <summary>
    /// Compares <paramref name="baseline"/> and <paramref name="candidate"/> summaries for the same
    /// event type, reporting added fields, fields absent from the candidate sample, observed type
    /// changes, presence changes, and sample counts.
    /// </summary>
    public static EventShapeComparison Compare(EventShapeSummary baseline, EventShapeSummary candidate)
    {
        ArgumentNullException.ThrowIfNull(baseline);
        ArgumentNullException.ThrowIfNull(candidate);

        if (!string.Equals(baseline.EventType, candidate.EventType, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Cannot compare shapes for different event types ('{baseline.EventType}' vs '{candidate.EventType}').",
                nameof(candidate));
        }

        var baselineMap = new Dictionary<string, EventFieldShape>(baseline.Fields.Count, StringComparer.Ordinal);
        foreach (EventFieldShape field in baseline.Fields)
        {
            baselineMap[field.Path] = field;
        }

        var candidateMap = new Dictionary<string, EventFieldShape>(candidate.Fields.Count, StringComparer.Ordinal);
        foreach (EventFieldShape field in candidate.Fields)
        {
            candidateMap[field.Path] = field;
        }

        var added = new List<EventFieldShape>();
        var absent = new List<EventFieldShape>();
        var typeChanges = new List<EventFieldTypeChange>();
        var presenceChanges = new List<EventFieldPresenceChange>();

        var allPaths = new SortedSet<string>(baselineMap.Keys, StringComparer.Ordinal);
        allPaths.UnionWith(candidateMap.Keys);

        foreach (string path in allPaths)
        {
            bool inBaseline = baselineMap.TryGetValue(path, out EventFieldShape? baseField);
            bool inCandidate = candidateMap.TryGetValue(path, out EventFieldShape? candField);

            if (!inBaseline && inCandidate)
            {
                added.Add(candField!);
                continue;
            }

            if (inBaseline && !inCandidate)
            {
                absent.Add(baseField!);
                continue;
            }

            if (inBaseline && inCandidate)
            {
                EventJsonValueKind[] addedKinds = [.. candField!.ObservedKinds.Except(baseField!.ObservedKinds).OrderBy(static kind => (int)kind)];
                EventJsonValueKind[] removedKinds = [.. baseField.ObservedKinds.Except(candField.ObservedKinds).OrderBy(static kind => (int)kind)];

                if (addedKinds.Length > 0 || removedKinds.Length > 0)
                {
                    typeChanges.Add(new EventFieldTypeChange(
                        path,
                        baseField,
                        candField,
                        baseField.ObservedKinds,
                        candField.ObservedKinds,
                        Array.AsReadOnly(addedKinds),
                        Array.AsReadOnly(removedKinds)));
                }
                else if (baseField.HasMissing != candField.HasMissing)
                {
                    presenceChanges.Add(new EventFieldPresenceChange(path, baseField, candField));
                }
            }
        }

        IReadOnlyList<EventJsonValueKind> baselineRootKinds = EventShapeReadOnlyHelpers.FreezeKinds(baseline.RootKindCounts.Keys);
        IReadOnlyList<EventJsonValueKind> candidateRootKinds = EventShapeReadOnlyHelpers.FreezeKinds(candidate.RootKindCounts.Keys);
        bool rootKindsChanged = !baselineRootKinds.SequenceEqual(candidateRootKinds);

        return new EventShapeComparison(
            baseline.EntityPath,
            candidate.EntityPath,
            baseline.EventType,
            baseline.ValidSampleCount,
            candidate.ValidSampleCount,
            baseline.MalformedSampleCount,
            candidate.MalformedSampleCount,
            rootKindsChanged,
            baselineRootKinds,
            candidateRootKinds,
            Array.AsReadOnly(added.ToArray()),
            Array.AsReadOnly(absent.ToArray()),
            Array.AsReadOnly(typeChanges.ToArray()),
            Array.AsReadOnly(presenceChanges.ToArray()),
            baseline,
            candidate);
    }
}

internal static class EventShapeExporter
{
    internal static string ToJson(EventShapeSummary summary, bool indented)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = indented }))
        {
            WriteSummary(writer, summary);
        }

        return Encoding.UTF8.GetString(stream.ToArray());
    }

    internal static string ToJson(EventShapeComparison comparison, bool indented)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = indented }))
        {
            writer.WriteStartObject();
            writer.WriteString("baselineEntityPath", comparison.BaselineEntityPath);
            writer.WriteString("candidateEntityPath", comparison.CandidateEntityPath);
            writer.WriteString("eventType", comparison.EventType);
            writer.WriteNumber("baselineValidSampleCount", comparison.BaselineValidSampleCount);
            writer.WriteNumber("candidateValidSampleCount", comparison.CandidateValidSampleCount);
            writer.WriteNumber("baselineMalformedSampleCount", comparison.BaselineMalformedSampleCount);
            writer.WriteNumber("candidateMalformedSampleCount", comparison.CandidateMalformedSampleCount);
            writer.WriteBoolean("hasDifferences", comparison.HasDifferences);
            writer.WriteBoolean("rootKindsChanged", comparison.RootKindsChanged);

            writer.WritePropertyName("baselineRootKinds");
            WriteKindArray(writer, comparison.BaselineRootKinds);

            writer.WritePropertyName("candidateRootKinds");
            WriteKindArray(writer, comparison.CandidateRootKinds);

            writer.WritePropertyName("addedFields");
            WriteFieldArray(writer, comparison.AddedFields);

            writer.WritePropertyName("absentFields");
            WriteFieldArray(writer, comparison.AbsentFields);

            writer.WritePropertyName("typeChanges");
            writer.WriteStartArray();
            foreach (EventFieldTypeChange change in comparison.TypeChanges)
            {
                writer.WriteStartObject();
                writer.WriteString("path", change.Path);
                writer.WriteBoolean("isNullabilityOnlyChange", change.IsNullabilityOnlyChange);
                writer.WriteBoolean("hasNonNullTypeConflict", change.HasNonNullTypeConflict);

                writer.WritePropertyName("baselineKinds");
                WriteKindArray(writer, change.BaselineKinds);

                writer.WritePropertyName("candidateKinds");
                WriteKindArray(writer, change.CandidateKinds);

                writer.WritePropertyName("addedKinds");
                WriteKindArray(writer, change.AddedKinds);

                writer.WritePropertyName("removedKinds");
                WriteKindArray(writer, change.RemovedKinds);

                writer.WritePropertyName("baselineField");
                WriteField(writer, change.BaselineField);

                writer.WritePropertyName("candidateField");
                WriteField(writer, change.CandidateField);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();

            writer.WritePropertyName("presenceChanges");
            writer.WriteStartArray();
            foreach (EventFieldPresenceChange change in comparison.PresenceChanges)
            {
                writer.WriteStartObject();
                writer.WriteString("path", change.Path);
                writer.WritePropertyName("baselineField");
                WriteField(writer, change.BaselineField);
                writer.WritePropertyName("candidateField");
                WriteField(writer, change.CandidateField);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();

            writer.WritePropertyName("baseline");
            WriteSummary(writer, comparison.Baseline);

            writer.WritePropertyName("candidate");
            WriteSummary(writer, comparison.Candidate);
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(stream.ToArray());
    }

    internal static string FormatReport(EventShapeSummary summary)
    {
        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture,
            $"Event shape summary: entity={summary.EntityPath}, eventType={summary.EventType}");
        sb.AppendLine(CultureInfo.InvariantCulture,
            $"Samples: valid={summary.ValidSampleCount}, malformed={summary.MalformedSampleCount}, " +
            $"oversized={summary.OversizedSampleCount}, skippedByLimit={summary.SkippedBySampleLimitCount}, " +
            $"ignored={summary.IgnoredMessageCount}");
        sb.AppendLine(CultureInfo.InvariantCulture,
            $"Allowlist: {(summary.AllowlistApplied ? "enabled" : "none")}, " +
            $"limitsReached={summary.Truncation.AnyLimitReached}");

        if (summary.Fields.Count == 0)
        {
            sb.AppendLine("Fields: <none>");
        }
        else
        {
            sb.AppendLine("Fields:");
            foreach (EventFieldShape field in summary.Fields)
            {
                sb.AppendLine(CultureInfo.InvariantCulture,
                    $"  - {field.Path}: kinds=[{FormatKinds(field.ObservedKinds)}], " +
                    $"present={field.PresentSampleCount}, null={field.NullSampleCount}, missing={field.MissingSampleCount}");
            }
        }

        return sb.ToString();
    }

    internal static string FormatReport(EventShapeComparison comparison)
    {
        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture,
            $"Event shape comparison: eventType={comparison.EventType} " +
            $"({comparison.BaselineEntityPath} [{comparison.BaselineValidSampleCount} valid] -> " +
            $"{comparison.CandidateEntityPath} [{comparison.CandidateValidSampleCount} valid])");

        if (comparison.RootKindsChanged)
        {
            sb.AppendLine(CultureInfo.InvariantCulture,
                $"Root kinds changed: [{FormatKinds(comparison.BaselineRootKinds)}] -> [{FormatKinds(comparison.CandidateRootKinds)}]");
        }

        if (comparison.AddedFields.Count > 0)
        {
            sb.AppendLine("Added fields:");
            foreach (EventFieldShape field in comparison.AddedFields)
            {
                sb.AppendLine(CultureInfo.InvariantCulture,
                    $"  + {field.Path}: kinds=[{FormatKinds(field.ObservedKinds)}], " +
                    $"present={field.PresentSampleCount}, null={field.NullSampleCount}, missing={field.MissingSampleCount}");
            }
        }

        if (comparison.AbsentFields.Count > 0)
        {
            sb.AppendLine("Absent from candidate:");
            foreach (EventFieldShape field in comparison.AbsentFields)
            {
                sb.AppendLine(CultureInfo.InvariantCulture,
                    $"  - {field.Path}: baselineKinds=[{FormatKinds(field.ObservedKinds)}], " +
                    $"baselinePresent={field.PresentSampleCount}, baselineNull={field.NullSampleCount}, baselineMissing={field.MissingSampleCount}");
            }
        }

        if (comparison.TypeChanges.Count > 0)
        {
            sb.AppendLine("Type changes:");
            foreach (EventFieldTypeChange change in comparison.TypeChanges)
            {
                sb.AppendLine(CultureInfo.InvariantCulture,
                    $"  ~ {change.Path}: [{FormatKinds(change.BaselineKinds)}] -> [{FormatKinds(change.CandidateKinds)}] " +
                    $"(baseline present={change.BaselineField.PresentSampleCount}/null={change.BaselineField.NullSampleCount}/missing={change.BaselineField.MissingSampleCount}; " +
                    $"candidate present={change.CandidateField.PresentSampleCount}/null={change.CandidateField.NullSampleCount}/missing={change.CandidateField.MissingSampleCount})");
            }
        }

        if (!comparison.HasDifferences && comparison.PresenceChanges.Count == 0)
        {
            sb.AppendLine("No observed shape differences.");
        }

        return sb.ToString();
    }

    private static void WriteSummary(Utf8JsonWriter writer, EventShapeSummary summary)
    {
        writer.WriteStartObject();
        writer.WriteString("entityPath", summary.EntityPath);
        writer.WriteString("eventType", summary.EventType);
        writer.WriteNumber("totalMatchedMessageCount", summary.TotalMatchedMessageCount);
        writer.WriteNumber("ignoredMessageCount", summary.IgnoredMessageCount);
        writer.WriteNumber("validSampleCount", summary.ValidSampleCount);
        writer.WriteNumber("malformedSampleCount", summary.MalformedSampleCount);
        writer.WriteNumber("oversizedSampleCount", summary.OversizedSampleCount);
        writer.WriteNumber("skippedBySampleLimitCount", summary.SkippedBySampleLimitCount);
        writer.WriteNumber("depthTruncatedSampleCount", summary.DepthTruncatedSampleCount);
        writer.WriteBoolean("allowlistApplied", summary.AllowlistApplied);

        writer.WritePropertyName("truncation");
        writer.WriteStartObject();
        writer.WriteBoolean("anyLimitReached", summary.Truncation.AnyLimitReached);
        writer.WriteBoolean("sampleLimitReached", summary.Truncation.SampleLimitReached);
        writer.WriteBoolean("fieldLimitReached", summary.Truncation.FieldLimitReached);
        writer.WriteBoolean("depthLimitReached", summary.Truncation.DepthLimitReached);
        writer.WriteBoolean("fieldPathLengthLimitReached", summary.Truncation.FieldPathLengthLimitReached);
        writer.WriteBoolean("arrayElementLimitReached", summary.Truncation.ArrayElementLimitReached);
        writer.WriteNumber("oversizedSamplesSkipped", summary.Truncation.OversizedSamplesSkipped);
        writer.WriteNumber("omittedFieldObservationCount", summary.Truncation.OmittedFieldObservationCount);
        writer.WriteNumber("filteredFieldObservationCount", summary.Truncation.FilteredFieldObservationCount);
        writer.WriteEndObject();

        writer.WritePropertyName("rootKindCounts");
        WriteKindCounts(writer, summary.RootKindCounts);

        writer.WritePropertyName("fields");
        WriteFieldArray(writer, summary.Fields);
        writer.WriteEndObject();
    }

    private static void WriteFieldArray(Utf8JsonWriter writer, IReadOnlyList<EventFieldShape> fields)
    {
        writer.WriteStartArray();
        foreach (EventFieldShape field in fields)
        {
            WriteField(writer, field);
        }

        writer.WriteEndArray();
    }

    private static void WriteField(Utf8JsonWriter writer, EventFieldShape field)
    {
        writer.WriteStartObject();
        writer.WriteString("path", field.Path);
        writer.WriteNumber("presentSampleCount", field.PresentSampleCount);
        writer.WriteNumber("missingSampleCount", field.MissingSampleCount);
        writer.WriteNumber("nullSampleCount", field.NullSampleCount);
        writer.WriteNumber("nonNullSampleCount", field.NonNullSampleCount);
        writer.WritePropertyName("observedKinds");
        WriteKindArray(writer, field.ObservedKinds);
        writer.WritePropertyName("kindSampleCounts");
        WriteKindCounts(writer, field.KindSampleCounts);
        writer.WriteEndObject();
    }

    private static void WriteKindArray(Utf8JsonWriter writer, IReadOnlyList<EventJsonValueKind> kinds)
    {
        writer.WriteStartArray();
        foreach (EventJsonValueKind kind in kinds)
        {
            writer.WriteStringValue(FormatKind(kind));
        }

        writer.WriteEndArray();
    }

    private static void WriteKindCounts(Utf8JsonWriter writer, IReadOnlyDictionary<EventJsonValueKind, int> counts)
    {
        writer.WriteStartObject();
        foreach (EventJsonValueKind kind in Enum.GetValues<EventJsonValueKind>())
        {
            if (counts.TryGetValue(kind, out int count))
            {
                writer.WriteNumber(FormatKind(kind), count);
            }
        }

        writer.WriteEndObject();
    }

    private static string FormatKinds(IReadOnlyList<EventJsonValueKind> kinds) =>
        string.Join(", ", kinds.Select(FormatKind));

    private static string FormatKind(EventJsonValueKind kind) => kind switch
    {
        EventJsonValueKind.Null => "null",
        EventJsonValueKind.Boolean => "boolean",
        EventJsonValueKind.Number => "number",
        EventJsonValueKind.String => "string",
        EventJsonValueKind.Array => "array",
        EventJsonValueKind.Object => "object",
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };
}
