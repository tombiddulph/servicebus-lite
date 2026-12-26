using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal sealed class RuleManager(QueueMetadataStore store) : IRuleManager
{
    public Task<RuleSet> GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        Execute(target, cancellationToken);

    public Task<RuleSet> CreateAsync(SaveRule request, CancellationToken cancellationToken) =>
        Execute(request?.Target, cancellationToken, request?.Version, (topic, sub) =>
            store.TryAddRule(topic, sub.Name, Parse(request!.Rule)));

    public Task<RuleSet> UpdateAsync(SaveRule request, CancellationToken cancellationToken) =>
        Execute(request?.Target, cancellationToken, request?.Version, (topic, sub) =>
        {
            var rule = Parse(request!.Rule);
            if (!sub.Rules.Any(existing => existing.Name == rule.Name))
            {
                throw Missing();
            }

            return store.TryUpdateRule(topic, sub.Name, rule);
        });

    public Task<RuleSet> DeleteAsync(DeleteRule request, CancellationToken cancellationToken) =>
        Execute(request?.Target, cancellationToken, request?.Version, (topic, sub) =>
        {
            if (string.IsNullOrWhiteSpace(request!.Name) || request.Confirmation != request.Name)
            {
                throw Invalid("Type the exact rule name to confirm deletion.");
            }

            if (!sub.Rules.Any(existing => existing.Name == request.Name))
            {
                throw Missing();
            }

            return store.TryRemoveRule(topic, sub.Name, request.Name);
        });

    public RuleTrial Simulate(RuleDefinition rule, IReadOnlyDictionary<string, JsonElement> sample)
    {
        var draft = Parse(rule with { Name = "sample" });
        var system = new Dictionary<string, object?>();
        var application = new Dictionary<string, object?>();
        foreach (var (key, value) in sample)
        {
            if (key.StartsWith("sys.", StringComparison.OrdinalIgnoreCase))
            {
                if (value.ValueKind != JsonValueKind.String ||
                    !SystemPropertyNames.TryGetValue(key[4..], out string? name))
                {
                    throw Invalid("Use a supported sys. name and a string value for system properties.");
                }

                string? text = value.GetString();
                system[name] = text;
                if (name is "Subject" or "Label")
                {
                    system["Subject"] = text;
                    system["Label"] = text;
                }

                continue;
            }
            application[key] = value.ValueKind switch
            {
                JsonValueKind.Null => null,
                JsonValueKind.String => value.GetString(),
                JsonValueKind.True or JsonValueKind.False => value.GetBoolean(),
                JsonValueKind.Number when value.TryGetInt32(out var i) => i,
                JsonValueKind.Number when value.TryGetInt64(out var l) => l,
                JsonValueKind.Number when value.TryGetDecimal(out var m) => m,
                JsonValueKind.Number when value.TryGetDouble(out var d) && double.IsFinite(d) => d,
                _ => throw Invalid("Use strings, booleans, finite numbers or null for sample properties.")
            };
        }
        var sub = new SubscriptionConfiguration("sample", new(null, null, null, null, null, null, null), [draft]);
        var result = SubscriptionRouter.Preview(sub, system, application, store.SqlOptions).Rules.Single();
        return new(result.Matched, result.Changes.ToDictionary(change => change.Name, change =>
            change.After is decimal number ? new("decimal", XmlConvert.ToString(number)) : ManagementEnvelope.Property(change.After)));
    }

    private Task<RuleSet> Execute(EntityTarget? target, CancellationToken ct, string? version = null,
        Func<string, SubscriptionConfiguration, TopicMutationResult>? mutate = null)
    {
        ct.ThrowIfCancellationRequested();
        if (target is not { Kind: EntityKind.Subscription, Topic: { } parent } ||
            !QueueMetadataStore.IsValidEntityName(parent) || !QueueMetadataStore.IsValidEntityName(target.Name))
        {
            throw Invalid("Select a subscription and its parent topic.");
        }

        SubscriptionConfiguration Find(TopicMetadata topic) =>
            topic.Configuration.Subscriptions.FirstOrDefault(s => s.Name.Equals(target.Name, StringComparison.OrdinalIgnoreCase))
            ?? throw Missing();

        try
        {
            return Task.FromResult(store.WithMetadataLock(() =>
            {
                ct.ThrowIfCancellationRequested();
                var topic = store.GetTopic(parent) ?? throw Missing();
                var sub = Find(topic);
                if (mutate is not null)
                {
                    if (store.IsConfigurationReadOnly(topic))
                    {
                        throw Invalid("Configured subscriptions are read-only.");
                    }

                    if (string.IsNullOrWhiteSpace(version))
                    {
                        throw Invalid("A subscription version is required.");
                    }

                    if (version != store.VersionOf(topic.Name, sub.Name))
                    {
                        throw new ManagementException(ManagementError.StaleTarget, "Subscription changed. Refresh rules before editing.");
                    }

                    var result = mutate(topic.Name, sub);
                    if (result == TopicMutationResult.AlreadyExists)
                    {
                        throw Invalid("A rule with this name already exists.");
                    }

                    if (result != TopicMutationResult.Success)
                    {
                        throw Missing();
                    }

                    sub = Find(store.GetTopic(parent)!);
                }
                return new RuleSet(new(EntityKind.Subscription, sub.Name, topic.Name), store.VersionOf(topic.Name, sub.Name),
                    store.IsConfigurationReadOnly(topic), sub.Rules.Count == 0 && sub.CreateDefaultRuleWhenEmpty,
                    [.. sub.Rules.Select(Describe)], store.SqlOptions.MaxLength, store.SqlOptions.MaxExpressions);
            }));
        }
        catch (SqliteException ex)
        {
            throw new ManagementException(AmqpStorageError.IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                "Cannot access broker metadata.");
        }
    }

    private RuleConfiguration Parse(RuleDefinition? rule)
    {
        if (rule is null || string.IsNullOrWhiteSpace(rule.Name) || rule.Name.Length > 50 ||
            rule.Name is "." or ".." || rule.Name.IndexOfAny(['/', '\\', '?', '#', '%']) >= 0 ||
            rule.Name.Any(c => char.IsWhiteSpace(c) || char.IsControl(c)))
        {
            throw Invalid("Enter a rule name of 1–50 characters without whitespace or URL separators.");
        }

        try
        {
            RuleFilter filter = rule switch
            {
                { SqlFilter: { } expression, Correlation: null } => new SqlRuleFilter(expression),
                { SqlFilter: null, SqlAction: null, Correlation: { } c } =>
                    new CorrelationRuleFilter(c.CorrelationId, c.ContentType, c.Subject, c.MessageId, c.ReplyTo,
                        c.ReplyToSessionId, c.SessionId, c.To, c.ApplicationProperties?.ToDictionary(
                            pair => pair.Key, pair => Scalar(pair.Key, pair.Value), StringComparer.Ordinal) ?? []),
                _ => throw Invalid("Choose one filter. Actions require a SQL filter.")
            };
            // Validate the same representation used by SDK administration and durable recovery.
            var xml = SubscriptionRuleAdministration.SerializeRule(new(rule.Name, filter, rule.SqlAction));
            var parsed = SubscriptionRuleXmlParser.ParseRule(xml, store.SqlOptions);
            if (filter is CorrelationRuleFilter expected && parsed.Filter is CorrelationRuleFilter stored &&
                (expected with { Properties = stored.Properties } != stored ||
                 expected.Properties.Any(pair => !stored.Properties.TryGetValue(pair.Key, out var actual) ||
                     !JsonElement.DeepEquals(pair.Value, actual) || Describe(pair.Value).Type != Describe(actual).Type)))
            {
                throw Invalid("Correlation values must preserve their text, type and precision in Service Bus XML.");
            }

            return parsed;
        }
        catch (ConfigurationParseException ex)
        {
            var field = ex.Path.Contains(".Action.", StringComparison.Ordinal) ? "SQL action" : "SQL filter";
            var reason = ex.InnerException is SqlParseException sql ? sql.Message : "Enter an expression.";
            throw Invalid($"{field}: {reason}");
        }
        catch (Exception ex) when (ex is XmlException or ArgumentException or FormatException or OverflowException)
        {
            throw Invalid("Invalid rule text or correlation property value.");
        }
    }

    private static RuleDefinition Describe(RuleConfiguration rule) => rule.Filter switch
    {
        SqlRuleFilter sql => new(rule.Name, sql.Expression, rule.ActionExpression),
        CorrelationRuleFilter c => new(rule.Name, Correlation: new(c.CorrelationId, c.ContentType, c.Label, c.MessageId,
            c.ReplyTo, c.ReplyToSessionId, c.SessionId, c.To,
            c.Properties.ToDictionary(pair => pair.Key, pair => Describe(pair.Value), StringComparer.Ordinal))),
        _ => throw Invalid("Unsupported rule filter.")
    };

    private static PropertyValue Describe(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.String => new("string", value.GetString()),
        JsonValueKind.True or JsonValueKind.False => new("boolean", value.GetRawText()),
        _ => new(value.TryGetInt32(out _) ? "int" : value.TryGetInt64(out _) ? "long" :
            value.TryGetDecimal(out _) ? "decimal" : "double", value.GetRawText())
    };

    private static JsonElement Scalar(string key, PropertyValue? property)
    {
        if (string.IsNullOrWhiteSpace(key) || property?.Value is not { } text)
        {
            throw Invalid("Every correlation property needs a name and a non-null value.");
        }

        if (property.Type == "string")
        {
            return JsonSerializer.SerializeToElement(text, RuleManagerJsonContext.Default.String);
        }

        if (property.Type == "boolean" && bool.TryParse(text, out var flag))
        {
            return JsonSerializer.SerializeToElement(flag, RuleManagerJsonContext.Default.Boolean);
        }

        if (property.Type is "int" or "long" or "decimal" or "double")
        {
            try
            {
                var number = JsonElement.Parse(text);
                if (number.ValueKind == JsonValueKind.Number && double.IsFinite(number.GetDouble()))
                {
                    // The router infers numeric width from JSON; never silently change an exact-type match.
                    var type = Describe(number).Type;
                    if (type != property.Type)
                    {
                        throw Invalid($"The broker matches this number as {type}. Select {type}.");
                    }

                    return number;
                }
            }
            catch (JsonException)
            {
                throw Invalid("Use a number in JSON format, for example 42 or 3.5.");
            }
        }
        throw Invalid("Use a string, boolean or finite number matching the selected property type.");
    }

    private static readonly Dictionary<string, string> SystemPropertyNames = new(StringComparer.OrdinalIgnoreCase)
    {
        ["Subject"] = "Subject",
        ["Label"] = "Label",
        ["MessageId"] = "MessageId",
        ["CorrelationId"] = "CorrelationId",
        ["ContentType"] = "ContentType",
        ["SessionId"] = "SessionId",
        ["ReplyTo"] = "ReplyTo",
        ["ReplyToSessionId"] = "ReplyToSessionId",
        ["To"] = "To",
        ["PartitionKey"] = "PartitionKey",
        ["ViaPartitionKey"] = "ViaPartitionKey",
    };

    private static ManagementException Invalid(string message) => new(ManagementError.InvalidRequest, message);
    private static ManagementException Missing() => new(ManagementError.NotFound, "Subscription or rule not found.");
}

[JsonSerializable(typeof(string), TypeInfoPropertyName = "String")]
[JsonSerializable(typeof(bool), TypeInfoPropertyName = "Boolean")]
internal sealed partial class RuleManagerJsonContext : JsonSerializerContext;
