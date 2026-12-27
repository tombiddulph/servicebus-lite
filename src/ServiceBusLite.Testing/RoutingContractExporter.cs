using System.Text;
using System.Text.Json;

namespace ServiceBusLite.Testing;

internal static class RoutingContractExporter
{
    internal static string ToJson(RoutingContractComparison comparison, bool indented)
    {
        using var stream = new MemoryStream();
        using (
            var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = indented })
        )
        {
            writer.WriteStartObject();
            writer.WriteString("topic", comparison.Topic);
            writer.WriteBoolean("isComplete", comparison.IsComplete);
            writer.WriteBoolean("isMatch", comparison.IsMatch);
            writer.WriteBoolean("hasDifferences", comparison.HasDifferences);
            writer.WriteBoolean("hasObservedDifferences", comparison.HasObservedDifferences);
            writer.WriteBoolean("baselineTruncated", comparison.BaselineTruncated);
            writer.WriteBoolean("candidateTruncated", comparison.CandidateTruncated);
            WriteCounts(writer, "subscriptions", comparison.Subscriptions);
            WriteCounts(writer, "matchedRules", comparison.MatchedRules);
            WriteCounts(writer, "destinations", comparison.Destinations);
            WriteHops(writer, "baselineHops", comparison.BaselineHops);
            WriteHops(writer, "candidateHops", comparison.CandidateHops);
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static void WriteCounts(
        Utf8JsonWriter writer,
        string name,
        IReadOnlyList<RoutingContractCount> counts
    )
    {
        writer.WriteStartArray(name);
        foreach (RoutingContractCount count in counts)
        {
            writer.WriteStartObject();
            writer.WriteString("topic", count.Topic);
            writer.WriteString("name", count.Name);
            writer.WriteString("detail", count.Detail);
            writer.WriteNumber("baseline", count.Baseline);
            writer.WriteNumber("candidate", count.Candidate);
            writer.WriteNumber("delta", count.Delta);
            writer.WriteEndObject();
        }
        writer.WriteEndArray();
    }

    private static void WriteHops(
        Utf8JsonWriter writer,
        string name,
        IReadOnlyList<RoutingContractHop> hops
    )
    {
        writer.WriteStartArray(name);
        foreach (RoutingContractHop hop in hops)
        {
            writer.WriteStartObject();
            writer.WriteNumber("depth", hop.Depth);
            writer.WriteStartObject("from");
            writer.WriteString("kind", hop.From.Kind.ToString());
            writer.WriteString("name", hop.From.Name);
            writer.WriteString("topic", hop.From.Topic);
            writer.WriteEndObject();
            if (hop.SourceCopyIndex is int index)
            {
                writer.WriteNumber("sourceCopyIndex", index);
            }
            else
            {
                writer.WriteNull("sourceCopyIndex");
            }
            writer.WriteString("toName", hop.ToName);
            writer.WriteString("toKind", hop.ToKind?.ToString());
            writer.WriteString("status", hop.Status.ToString());
            writer.WriteString("forwardTo", hop.ForwardTo);
            writer.WriteEndObject();
        }
        writer.WriteEndArray();
    }
}
