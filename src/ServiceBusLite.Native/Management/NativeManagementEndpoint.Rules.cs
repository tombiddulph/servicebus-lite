using System.Buffers;
using System.Collections;
using System.Globalization;
using System.Text.Json;
using System.Xml;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Management;

internal sealed partial class NativeManagementEndpoint
{
    private const string EnumerateRulesOperation = "com.microsoft:enumerate-rules";
    private const string AddRuleOperation = "com.microsoft:add-rule";
    private const string RemoveRuleOperation = "com.microsoft:remove-rule";
    private const string RuleDescriptionDescriptor = "com.microsoft:rule-description:list";
    private const string SqlFilterDescriptor = "com.microsoft:sql-filter:list";
    private const string TrueFilterDescriptor = "com.microsoft:true-filter:list";
    private const string FalseFilterDescriptor = "com.microsoft:false-filter:list";
    private const string CorrelationFilterDescriptor = "com.microsoft:correlation-filter:list";
    private const string SqlRuleActionDescriptor = "com.microsoft:sql-rule-action:list";
    private const string EmptyRuleActionDescriptor = "com.microsoft:empty-rule-action:list";
    private const string EntityAlreadyExistsCondition = "com.microsoft:entity-already-exists";
    private const string NotFoundCondition = "amqp:not-found";

    private static bool IsRuleOperation(string operation) =>
        operation is EnumerateRulesOperation or AddRuleOperation or RemoveRuleOperation;

    private AmqpMap ProcessRuleRequest(
        NativeEntityBinding binding,
        string operation,
        AmqpMap body,
        Dictionary<string, object?> properties)
    {
        if (_store is null)
        {
            throw new InvalidOperationException("Rule management is not enabled.");
        }

        if (!TryResolveSubscription(_store, binding.EntityName,
            out TopicMetadata topic, out SubscriptionConfiguration subscription))
        {
            SetRuleStatus(properties, 404, "The subscription was not found.", NotFoundCondition);
            return EmptyMap();
        }

        return operation switch
        {
            EnumerateRulesOperation => EnumerateRules(subscription, body),
            AddRuleOperation => AddRule(_store, topic, subscription, body, properties),
            RemoveRuleOperation => RemoveRule(_store, topic, subscription, body, properties),
            _ => throw new ArgumentException("Unsupported management operation."),
        };
    }

    private static bool TryResolveSubscription(
        QueueMetadataStore store,
        string entityName,
        out TopicMetadata topic,
        out SubscriptionConfiguration subscription)
    {
        topic = null!;
        subscription = null!;
        const string marker = "/Subscriptions/";
        int index = entityName.IndexOf(marker, StringComparison.OrdinalIgnoreCase);
        if (index <= 0)
        {
            return false;
        }

        string topicName = entityName[..index];
        string subscriptionName = entityName[(index + marker.Length)..];
        if (subscriptionName.Length == 0 || subscriptionName.Contains('/'))
        {
            return false;
        }

        TopicMetadata? foundTopic = store.GetTopic(topicName);
        SubscriptionConfiguration? foundSubscription = foundTopic?.Configuration.Subscriptions
            .FirstOrDefault(candidate => candidate.Name.Equals(subscriptionName, StringComparison.OrdinalIgnoreCase));
        if (foundTopic is null || foundSubscription is null)
        {
            return false;
        }

        topic = foundTopic;
        subscription = foundSubscription;
        return true;
    }

    private static AmqpMap EnumerateRules(SubscriptionConfiguration subscription, AmqpMap body)
    {
        int skip = ReadOptionalInt32(body, "skip", 0);
        int top = ReadOptionalInt32(body, "top", 100);
        if (skip < 0 || top < 0 || top > MaxCollectionItems)
        {
            throw new ArgumentOutOfRangeException(nameof(body));
        }

        IEnumerable<RuleConfiguration> rules = subscription.Rules;
        if (subscription.Rules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty)
        {
            rules = [new RuleConfiguration(Rule.DefaultName, new SqlRuleFilter("1=1"), null)];
        }

        var items = new List<AmqpMap>();
        foreach (RuleConfiguration rule in rules.Skip(skip).Take(top))
        {
            items.Add(MapOf(new KeyValuePair<string, object?>(
                "rule-description", EncodeRuleDescription(rule))));
        }

        return MapOf(new KeyValuePair<string, object?>("rules", items));
    }

    private static AmqpMap AddRule(
        QueueMetadataStore store,
        TopicMetadata topic,
        SubscriptionConfiguration subscription,
        AmqpMap body,
        Dictionary<string, object?> properties)
    {
        if (store.IsConfigurationReadOnly(topic))
        {
            throw new InvalidOperationException("Configured subscriptions are read-only.");
        }

        string ruleName = RequiredString(body, "rule-name");
        if (!TryGet(body, "rule-description", out object? rawDescription) || rawDescription is null)
        {
            throw new ArgumentException("Missing management field 'rule-description'.");
        }

        RuleConfiguration rule = ParseRuleDescription(ruleName, rawDescription, store.SqlOptions);
        TopicMutationResult result = store.TryAddRule(topic.Name, subscription.Name, rule);
        return result switch
        {
            TopicMutationResult.Success => EmptyMap(),
            TopicMutationResult.AlreadyExists => RuleStatus(properties, 409,
                "A rule with this name already exists.", EntityAlreadyExistsCondition),
            TopicMutationResult.ConfigurationOwned => throw new InvalidOperationException("Configured subscriptions are read-only."),
            _ => RuleStatus(properties, 404, "The subscription was not found.", NotFoundCondition),
        };
    }

    private static AmqpMap RuleStatus(
        Dictionary<string, object?> properties,
        int statusCode,
        string description,
        string errorCondition)
    {
        SetRuleStatus(properties, statusCode, description, errorCondition);
        return EmptyMap();
    }

    private static AmqpMap RemoveRule(
        QueueMetadataStore store,
        TopicMetadata topic,
        SubscriptionConfiguration subscription,
        AmqpMap body,
        Dictionary<string, object?> properties)
    {
        if (store.IsConfigurationReadOnly(topic))
        {
            throw new InvalidOperationException("Configured subscriptions are read-only.");
        }

        string ruleName = RequiredString(body, "rule-name");
        if (string.IsNullOrWhiteSpace(ruleName))
        {
            throw new ArgumentException("Management field 'rule-name' must be a non-empty string.");
        }

        TopicMutationResult result = store.TryRemoveRule(topic.Name, subscription.Name, ruleName);
        return result switch
        {
            TopicMutationResult.Success => EmptyMap(),
            TopicMutationResult.AlreadyExists => RuleStatus(properties, 409,
                "A rule with this name already exists.", EntityAlreadyExistsCondition),
            TopicMutationResult.ConfigurationOwned => throw new InvalidOperationException("Configured subscriptions are read-only."),
            _ => RuleStatus(properties, 404, "The rule was not found.", NotFoundCondition),
        };
    }

    private static void SetRuleStatus(
        Dictionary<string, object?> properties,
        int statusCode,
        string description,
        string errorCondition)
    {
        properties.Clear();
        properties["statusCode"] = statusCode;
        properties["statusDescription"] = description;
        properties["errorCondition"] = new AmqpSymbol(errorCondition);
    }

    private static RuleConfiguration ParseRuleDescription(string ruleName, object rawDescription, SqlOptions sqlOptions)
    {
        ValidateRuleName(ruleName);
        RuleFilter filter;
        string? actionExpression;
        if (rawDescription is AmqpMap descriptionMap)
        {
            filter = ParseFilterMap(descriptionMap);
            actionExpression = ParseActionMap(descriptionMap);
        }
        else if (rawDescription is DescribedType describedDescription)
        {
            (filter, actionExpression) = ParseDescribedRuleDescription(describedDescription);
        }
        else
        {
            throw new ArgumentException("Management field 'rule-description' must be a map.");
        }

        if (filter is CorrelationRuleFilter && actionExpression is not null)
        {
            throw new ArgumentException("Actions require a SQL filter.");
        }

        try
        {
            string xml = SubscriptionRuleAdministration.SerializeRule(
                new RuleConfiguration(ruleName, filter, actionExpression));
            return SubscriptionRuleXmlParser.ParseRule(xml, sqlOptions);
        }
        catch (ConfigurationParseException exception)
        {
            throw new ArgumentException($"Invalid rule: {exception.Message}", nameof(rawDescription), exception);
        }
        catch (Exception exception) when (exception is XmlException or ArgumentException or FormatException
            or OverflowException or NotSupportedException or SqlParseException)
        {
            throw new ArgumentException("Invalid rule text or correlation property value.", nameof(rawDescription), exception);
        }
    }

    private static void ValidateRuleName(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > 50 ||
            name is "." or ".." || name.IndexOfAny(['/', '\\', '?', '#', '%']) >= 0 ||
            name.Any(c => char.IsWhiteSpace(c) || char.IsControl(c)))
        {
            throw new ArgumentException("Invalid rule name.", nameof(name));
        }
    }

    private static RuleFilter ParseFilterMap(AmqpMap description)
    {
        bool hasSql = ContainsKey(description, "sql-filter");
        bool hasCorrelation = ContainsKey(description, "correlation-filter");
        bool hasTrue = ContainsKey(description, "true-filter");
        bool hasFalse = ContainsKey(description, "false-filter");
        int filters = (hasSql ? 1 : 0) + (hasCorrelation ? 1 : 0) + (hasTrue ? 1 : 0) + (hasFalse ? 1 : 0);
        if (filters != 1)
        {
            throw new ArgumentException("Rule description must contain exactly one filter.");
        }

        if (hasSql)
        {
            return new SqlRuleFilter(ReadSqlExpression(GetValue(description, "sql-filter")));
        }

        if (hasTrue)
        {
            return new SqlRuleFilter("1=1");
        }

        if (hasFalse)
        {
            return new SqlRuleFilter("1=0");
        }

        return ParseCorrelationFilter(GetValue(description, "correlation-filter"));
    }

    private static string? ParseActionMap(AmqpMap description)
    {
        if (!TryGet(description, "sql-rule-action", out object? raw) || raw is null)
        {
            return null;
        }

        if (raw is AmqpMap actionMap)
        {
            return ReadExpressionValue(actionMap);
        }

        if (raw is DescribedType describedAction)
        {
            return ReadDescribedAction(describedAction);
        }

        throw new ArgumentException("Invalid rule action.");
    }

    private static string ReadSqlExpression(object? raw) => raw switch
    {
        AmqpMap map => ReadExpressionValue(map),
        DescribedType described => ReadDescribedFilter(described) is SqlRuleFilter filter
            ? filter.Expression
            : throw new ArgumentException("Invalid rule filter."),
        _ => throw new ArgumentException("Invalid rule filter."),
    };

    private static string ReadExpressionValue(AmqpMap map)
    {
        if (!TryGet(map, "expression", out object? value) || value is not string expression ||
            string.IsNullOrWhiteSpace(expression))
        {
            throw new ArgumentException("Rule expression must be a non-empty string.");
        }

        return expression;
    }

    private static CorrelationRuleFilter ParseCorrelationFilter(object? raw)
    {
        if (raw is AmqpMap map)
        {
            return new CorrelationRuleFilter(
                OptionalMapString(map, "correlation-id"),
                OptionalMapString(map, "content-type"),
                OptionalMapString(map, "label"),
                OptionalMapString(map, "message-id"),
                OptionalMapString(map, "reply-to"),
                OptionalMapString(map, "reply-to-session-id"),
                OptionalMapString(map, "session-id"),
                OptionalMapString(map, "to"),
                ParseCorrelationProperties(GetValue(map, "properties")));
        }

        if (raw is DescribedType described)
        {
            if (ReadDescribedFilter(described) is CorrelationRuleFilter filter)
            {
                return filter;
            }
        }

        throw new ArgumentException("Invalid correlation filter.");
    }

    private static Dictionary<string, JsonElement> ParseCorrelationProperties(object? raw)
    {
        var properties = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (raw is null)
        {
            return properties;
        }

        if (raw is not AmqpMap map)
        {
            throw new ArgumentException("Correlation filter properties must be a map.");
        }

        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            string key = pair.Key.Key switch
            {
                string text when !string.IsNullOrWhiteSpace(text) => text,
                AmqpSymbol symbol when !string.IsNullOrWhiteSpace(symbol.Value) => symbol.Value,
                _ => throw new ArgumentException("Correlation property names must be non-empty strings."),
            };
            if (!properties.TryAdd(key, JsonScalar(pair.Value)))
            {
                throw new ArgumentException($"Correlation property '{key}' occurs more than once.");
            }
        }

        return properties;
    }

    private static JsonElement JsonScalar(object? value)
    {
        if (value is null)
        {
            throw new ArgumentException("Correlation property values cannot be null.");
        }

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            switch (value)
            {
                case string text:
                    writer.WriteStringValue(text);
                    break;
                case bool flag:
                    writer.WriteBooleanValue(flag);
                    break;
                case sbyte number:
                    writer.WriteNumberValue(number);
                    break;
                case byte number:
                    writer.WriteNumberValue(number);
                    break;
                case short number:
                    writer.WriteNumberValue(number);
                    break;
                case ushort number:
                    writer.WriteNumberValue(number);
                    break;
                case int number:
                    writer.WriteNumberValue(number);
                    break;
                case uint number:
                    writer.WriteNumberValue(number);
                    break;
                case long number:
                    writer.WriteNumberValue(number);
                    break;
                case ulong number:
                    writer.WriteNumberValue(number);
                    break;
                case float number when float.IsFinite(number):
                    writer.WriteNumberValue(number);
                    break;
                case double number when double.IsFinite(number):
                    writer.WriteNumberValue(number);
                    break;
                case decimal number:
                    writer.WriteNumberValue(number);
                    break;
                case AmqpDecimal number:
                    writer.WriteNumberValue(DecodeAmqpDecimal(number));
                    break;
                default:
                    throw new ArgumentException("Unsupported correlation property value.");
            }
        }

        using var document = JsonDocument.Parse(buffer.WrittenMemory);
        return document.RootElement.Clone();
    }

    private static decimal DecodeAmqpDecimal(AmqpDecimal value)
    {
        if (value.Width == 128)
        {
            return value.TryGetSdkDecimal(out decimal number)
                ? number
                : throw new ArgumentException("Unsupported decimal128 value.");
        }

        byte formatCode = value.Width switch
        {
            32 => 0x74,
            64 => 0x84,
            _ => throw new ArgumentException("Unsupported decimal width."),
        };
        byte[] bytes = new byte[value.Bytes.Length + 1];
        bytes[0] = formatCode;
        value.Bytes.Span.CopyTo(bytes.AsSpan(1));
        using var buffer = new ByteBuffer(bytes);
        return AmqpCodec.DecodeDecimal(buffer)
            ?? throw new ArgumentException("Invalid decimal value.");
    }

    private static string? OptionalMapString(AmqpMap map, string key)
    {
        if (!TryGet(map, key, out object? value) || value is null)
        {
            return null;
        }

        return value as string ??
            throw new ArgumentException($"Management field '{key}' must be a string.");
    }

    private static (RuleFilter Filter, string? Action) ParseDescribedRuleDescription(DescribedType described)
    {
        if (described.Value is not IList fields || fields.Count < 3)
        {
            throw new ArgumentException("Invalid rule description.");
        }

        RuleFilter filter = ParseDescribedFilterObject(fields[0]);
        string? action = fields[1] switch
        {
            null => null,
            DescribedType actionDescribed => ReadDescribedAction(actionDescribed),
            _ => throw new ArgumentException("Invalid rule action."),
        };
        return (filter, action);
    }

    private static RuleFilter ParseDescribedFilterObject(object? value) => value switch
    {
        DescribedType described => ReadDescribedFilter(described),
        AmqpMap map => ParseFilterMap(map),
        _ => throw new ArgumentException("Invalid rule filter."),
    };

    private static RuleFilter ReadDescribedFilter(DescribedType described)
    {
        string name = DescriptorName(described.Descriptor);
        IList fields = described.Value as IList ?? new List<object?>();
        if (string.Equals(name, TrueFilterDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 83483426823UL)
        {
            return new SqlRuleFilter("1=1");
        }

        if (string.Equals(name, FalseFilterDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 83483426824UL)
        {
            return new SqlRuleFilter("1=0");
        }

        if (string.Equals(name, SqlFilterDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 83483426822UL)
        {
            if (fields.Count < 1 || fields[0] is not string expression || string.IsNullOrWhiteSpace(expression))
            {
                throw new ArgumentException("SQL filter expression must be a non-empty string.");
            }

            return new SqlRuleFilter(expression);
        }

        if (string.Equals(name, CorrelationFilterDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 83483426825UL)
        {
            return new CorrelationRuleFilter(
                DescribedString(fields, 0),
                DescribedString(fields, 7),
                DescribedString(fields, 4),
                DescribedString(fields, 1),
                DescribedString(fields, 3),
                DescribedString(fields, 6),
                DescribedString(fields, 5),
                DescribedString(fields, 2),
                fields.Count > 8 ? ParseCorrelationProperties(fields[8]) : []);
        }

        throw new ArgumentException("Unsupported rule filter.");
    }

    private static string? ReadDescribedAction(DescribedType described)
    {
        string name = DescriptorName(described.Descriptor);
        if (string.Equals(name, EmptyRuleActionDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 1335734829061UL)
        {
            return null;
        }

        if (string.Equals(name, SqlRuleActionDescriptor, StringComparison.Ordinal) ||
            DescriptorCode(described.Descriptor) == 1335734829062UL)
        {
            IList fields = described.Value as IList ?? new List<object?>();
            if (fields.Count < 1 || fields[0] is not string expression || string.IsNullOrWhiteSpace(expression))
            {
                throw new ArgumentException("SQL rule action expression must be a non-empty string.");
            }

            return expression;
        }

        throw new ArgumentException("Unsupported rule action.");
    }

    private static string? DescribedString(IList fields, int index) =>
        index < fields.Count && fields[index] is string text ? text : null;

    private static string DescriptorName(object? descriptor) => descriptor switch
    {
        AmqpSymbol symbol => symbol.Value,
        string text => text,
        _ => string.Empty,
    };

    private static ulong DescriptorCode(object? descriptor) => descriptor switch
    {
        ulong code => code,
        long code when code >= 0 => (ulong)code,
        uint code => code,
        int code when code >= 0 => (ulong)code,
        _ => 0,
    };

    private static DescribedType EncodeRuleDescription(RuleConfiguration rule)
    {
        object filter = rule.Filter switch
        {
            CorrelationRuleFilter correlation => EncodeCorrelationFilter(correlation),
            SqlRuleFilter sql when rule.ActionExpression is null && sql.Expression == "1=1" =>
                new DescribedType(new AmqpSymbol(TrueFilterDescriptor), new List<object?>()),
            SqlRuleFilter sql when rule.ActionExpression is null && sql.Expression == "1=0" =>
                new DescribedType(new AmqpSymbol(FalseFilterDescriptor), new List<object?>()),
            SqlRuleFilter sql => new DescribedType(new AmqpSymbol(SqlFilterDescriptor),
                new List<object?> { sql.Expression }),
            _ => throw new NotSupportedException("Unsupported rule filter."),
        };
        object action = rule.ActionExpression is null
            ? new DescribedType(new AmqpSymbol(EmptyRuleActionDescriptor), new List<object?>())
            : new DescribedType(new AmqpSymbol(SqlRuleActionDescriptor),
                new List<object?> { rule.ActionExpression });
        return new DescribedType(new AmqpSymbol(RuleDescriptionDescriptor),
            new List<object?> { filter, action, rule.Name });
    }

    private static DescribedType EncodeCorrelationFilter(CorrelationRuleFilter filter)
    {
        var properties = new AmqpMap();
        foreach (KeyValuePair<string, JsonElement> pair in filter.Properties)
        {
            properties[new MapKey(pair.Key)] = JsonScalarValue(pair.Value);
        }

        return new DescribedType(new AmqpSymbol(CorrelationFilterDescriptor),
            new List<object?>
            {
                filter.CorrelationId,
                filter.MessageId,
                filter.To,
                filter.ReplyTo,
                filter.Label,
                filter.SessionId,
                filter.ReplyToSessionId,
                filter.ContentType,
                properties,
            });
    }

    private static object? JsonScalarValue(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Null => null,
        JsonValueKind.String => value.GetString(),
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Number when value.TryGetInt32(out int integer) => integer,
        JsonValueKind.Number when value.TryGetInt64(out long number) => number,
        JsonValueKind.Number when value.TryGetDecimal(out decimal exact) => exact,
        JsonValueKind.Number => value.GetDouble(),
        _ => throw new NotSupportedException("Unsupported correlation property value."),
    };

    private static int ReadOptionalInt32(AmqpMap body, string key, int fallback)
    {
        if (!TryGet(body, key, out object? raw) || raw is null)
        {
            return fallback;
        }

        return Convert.ToInt32(raw, CultureInfo.InvariantCulture);
    }
}
