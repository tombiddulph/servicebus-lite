using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal sealed partial class ConfigurationPreview(QueueMetadataStore store) : IConfigurationPreview
{
    private static readonly StringComparer Names = StringComparer.OrdinalIgnoreCase;

    internal sealed class DurationConverter : JsonConverter<TimeSpan>
    {
        public override TimeSpan Read(ref Utf8JsonReader reader, Type type, JsonSerializerOptions options) =>
            XmlConvert.ToTimeSpan(reader.GetString()!);

        public override void Write(Utf8JsonWriter writer, TimeSpan value, JsonSerializerOptions options) =>
            writer.WriteStringValue(XmlConvert.ToString(value));
    }

    public IReadOnlyList<ConfigurationTarget> ListDefinitions()
    {
        var (queues, topics) = store.ReadTopology();
        var targets = queues.Select(q => new ConfigurationTarget(q.Name, true)).ToList();
        foreach (var topic in topics)
        {
            targets.Add(new(topic.Name, false));
            foreach (var sub in topic.Configuration.Subscriptions)
            {
                targets.Add(new(topic.Name, false, sub.Name));
                foreach (var rule in sub.Rules)
                {
                    targets.Add(new(topic.Name, false, sub.Name, rule.Name));
                }
            }
        }
        return targets;
    }

    public ConfigurationExport Export(ConfigurationTarget? target = null)
    {
        var (queues, topics) = store.ReadTopology();
        var warnings = new List<string>();
        if (target is not null)
        {
            queues = [.. queues.Where(q => target is { IsQueue: true, Subscription: null, Rule: null }
                && Names.Equals(q.Name, target.Name))];
            topics = [.. topics.Where(t => !target.IsQueue && Names.Equals(t.Name, target.Name))];
            if (queues.Count + topics.Count == 0)
            {
                throw Missing();
            }
        }

        var projectedQueues = queues.Select(ProjectQueue).ToList();
        var projectedTopics = topics.Select(t => ProjectTopic(t.Configuration, target, warnings)).ToList();
        var root = new ConfigurationPreviewRoot(new ConfigurationPreviewUserConfig([
            new ConfigurationPreviewNamespace("sbemulatorns", projectedQueues, projectedTopics)
        ]));
        var json = JsonSerializer.SerializeToUtf8Bytes(root, ConfigurationPreviewJsonContext.Default.Root);
        Parse(json);
        return new(json, warnings);
    }

    private static ManagementException Missing() =>
        new(ManagementError.NotFound, "Definition no longer available. Refresh the list and select it again.");

    private static QueueConfiguration ProjectQueue(QueueMetadata queue)
    {
        try
        {
            var root = XElement.Parse(queue.DescriptionXml);
            var options = QueueMetadataOptionsMapper.Parse(root);
            XElement? Field(string name) => root.Element(root.Name.Namespace + name);
            return new(queue.Name, new QueueProperties(
                Field("DeadLetteringOnMessageExpiration") is null ? null : options.DeadLetterOnExpiration,
                options.DefaultTimeToLive,
                Field("DuplicateDetectionHistoryTimeWindow") is { } window ? XmlConvert.ToTimeSpan(window.Value) : null,
                Field("LockDuration") is null ? null : options.LockDuration,
                Field("MaxDeliveryCount") is null ? null : options.MaxDeliveryCount,
                (bool?)Field("RequiresDuplicateDetection"), (bool?)Field("RequiresSession"),
                options.ForwardDeadLetteredMessagesTo, options.ForwardTo, options.Status,
                Field("AutoDeleteOnIdle") is null ? null : options.AutoDeleteOnIdle,
                EnablePartitioning: Field("EnablePartitioning") is null ? null : options.EnablePartitioning));
        }
        catch (Exception ex) when (ex is XmlException or FormatException or OverflowException)
        {
            throw Invalid("A stored queue description contains invalid settings.");
        }
    }

    private static ConfigurationPreviewTopic ProjectTopic(
        TopicConfiguration topic,
        ConfigurationTarget? target,
        List<string> warnings)
    {
        IReadOnlyList<SubscriptionConfiguration> subscriptions = topic.Subscriptions;
        if (target?.Subscription is { } name)
        {
            subscriptions = [subscriptions.FirstOrDefault(s => Names.Equals(s.Name, name)) ?? throw Missing()];
        }
        else if (target?.Rule is not null)
        {
            throw Missing();
        }

        var projected = new List<ConfigurationPreviewSubscription>(subscriptions.Count);
        foreach (var sub in subscriptions)
        {
            IReadOnlyList<RuleConfiguration> rules = sub.Rules;
            if (target?.Rule is { } rule)
            {
                rules = [rules.FirstOrDefault(r => Names.Equals(r.Name, rule)) ?? throw Missing()];
            }

            if (rules.Count == 0 && !sub.CreateDefaultRuleWhenEmpty)
            {
                warnings.Add($"{topic.Name}/{sub.Name}: Config.json restores the match-all $Default rule for an empty list. " +
                    "Exported a match-none rule (1=0) to preserve no delivery.");
                rules = [new("match-none", new SqlRuleFilter("1=0"), null)];
            }
            var exportedProperties = sub.Properties with
            {
                UserMetadata = null,
                EnableBatchedOperations = null,
                DeadLetteringOnFilterEvaluationExceptions = null,
            };
            projected.Add(new(sub.Name, exportedProperties, [.. rules.Select(ProjectRule)]));
        }
        return new(topic.Name, topic.Properties, projected);
    }

    private static ConfigurationPreviewRule ProjectRule(RuleConfiguration rule) =>
        new(rule.Name, RuleProperties(rule));

    private static ConfigurationPreviewRuleProperties RuleProperties(RuleConfiguration rule) => rule.Filter switch
    {
        CorrelationRuleFilter filter => new("Correlation", CorrelationFilter: filter),
        SqlRuleFilter sql => new(
            "Sql",
            SqlFilter: new(sql.Expression),
            Action: rule.ActionExpression is null ? null : new(rule.ActionExpression)),
        _ => throw Invalid("Unsupported rule filter.")
    };

    private BrokerConfiguration Parse(ReadOnlyMemory<byte> file)
    {
        if (file.Length > IConfigurationPreview.MaxBytes)
        {
            throw Invalid("Config.json exceeds the 1 MiB limit. Use a smaller selection.");
        }

        try
        {
            var bytes = file.Span;
            if (bytes.StartsWith(Encoding.UTF8.Preamble))
            {
                bytes = bytes[Encoding.UTF8.Preamble.Length..];
            }

            var text = new UTF8Encoding(false, true).GetString(bytes);
            if (text.Contains("Endpoint=sb://", StringComparison.OrdinalIgnoreCase) ||
                text.Contains("SharedAccessKey=", StringComparison.OrdinalIgnoreCase))
            {
                throw Invalid("Remove connection strings from topology definitions.");
            }

            var config = ConfigJsonParser.Parse(text, store.SqlOptions);
            store.ValidateTopology(config);
            return config;
        }
        catch (ConfigurationParseException ex)
        {
            // The parser can quote submitted values and arbitrary property names.
            if (ex.InnerException is JsonException json)
            {
                throw Invalid($"Invalid JSON at line {json.LineNumber + 1}, byte {json.BytePositionInLine}.");
            }

            if (ex.Message.StartsWith("unsupported property", StringComparison.Ordinal))
            {
                throw Invalid("Unsupported property. Use only Config.json topology fields.");
            }

            if (ex.Path.Contains(".CorrelationFilter.Properties.", StringComparison.Ordinal))
            {
                throw Invalid("Correlation properties must be strings, booleans or finite numbers.");
            }

            var reason = ex.InnerException switch
            {
                Broker.Filters.SqlParseException => $"Invalid SQL or exceeded broker limits ({store.SqlOptions.MaxLength} characters, {store.SqlOptions.MaxExpressions} expressions)",
                FormatException or OverflowException => "Expected an ISO-8601 duration",
                _ => ex.Message.Split('\'', '(')[0].Trim()
            };
            throw Invalid($"{ex.Path}: {reason}.");
        }
        catch (Exception ex) when (ex is DecoderFallbackException or InvalidOperationException)
        {
            throw Invalid("Config.json must contain valid UTF-8 and Unicode strings.");
        }
        catch (ArgumentException)
        {
            throw Invalid("Invalid queue, topic or subscription name. Avoid reserved names, whitespace and slashes.");
        }
    }

    private static ManagementException Invalid(string message) => new(ManagementError.InvalidRequest, message);
}

internal sealed record ConfigurationPreviewRoot(ConfigurationPreviewUserConfig UserConfig);

internal sealed record ConfigurationPreviewUserConfig(IReadOnlyList<ConfigurationPreviewNamespace> Namespaces);

internal sealed record ConfigurationPreviewNamespace(
    string Name,
    IReadOnlyList<QueueConfiguration> Queues,
    IReadOnlyList<ConfigurationPreviewTopic> Topics);

internal sealed record ConfigurationPreviewTopic(
    string Name,
    TopicProperties Properties,
    IReadOnlyList<ConfigurationPreviewSubscription> Subscriptions);

internal sealed record ConfigurationPreviewSubscription(
    string Name,
    SubscriptionProperties Properties,
    IReadOnlyList<ConfigurationPreviewRule> Rules);

internal sealed record ConfigurationPreviewRule(string Name, ConfigurationPreviewRuleProperties Properties);

internal sealed record ConfigurationPreviewRuleProperties(
    string FilterType,
    ConfigurationPreviewSqlExpression? SqlFilter = null,
    ConfigurationPreviewSqlExpression? Action = null,
    CorrelationRuleFilter? CorrelationFilter = null);

internal sealed record ConfigurationPreviewSqlExpression(string SqlExpression);

[JsonSourceGenerationOptions(
    WriteIndented = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    UseStringEnumConverter = true,
    Converters = [typeof(ConfigurationPreview.DurationConverter)])]
[JsonSerializable(typeof(ConfigurationPreviewRoot), TypeInfoPropertyName = "Root")]
internal sealed partial class ConfigurationPreviewJsonContext : JsonSerializerContext;

[JsonSerializable(typeof(QueueProperties))]
[JsonSerializable(typeof(ConfigurationPreviewRuleProperties), TypeInfoPropertyName = "RuleProperties")]
internal sealed partial class ConfigurationPreviewCompareJsonContext : JsonSerializerContext;
