using System.Buffers;
using System.Text.Json;
using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Configuration;

public static class SubscriptionRuleXmlParser
{
    private static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";
    private static readonly XNamespace ServiceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private static readonly XNamespace Xsi = "http://www.w3.org/2001/XMLSchema-instance";
    private static readonly XNamespace Xsd = "http://www.w3.org/2001/XMLSchema";

    public static SubscriptionConfiguration ParseSubscription(string name, string atomXml)
        => ParseSubscription(name, atomXml, new SqlOptions());

    public static SubscriptionConfiguration ParseSubscription(string name, string atomXml, SqlOptions sqlOptions)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(sqlOptions);
        var description = Description(atomXml, "SubscriptionDescription");
        TimeSpan? lockDuration = null;
        TimeSpan? defaultTimeToLive = null;
        bool? deadLetterOnExpiration = null;
        int? maxDeliveryCount = null;
        bool? requiresSession = null;
        string? forwardTo = null;
        string? forwardDeadLetteredMessagesTo = null;
        string? userMetadata = null;
        bool? enableBatchedOperations = null;
        bool? deadLetteringOnFilterEvaluationExceptions = null;
        TimeSpan? autoDeleteOnIdle = null;
        var status = MessagingStatus.Active;
        var rules = new List<RuleConfiguration>();
        var childNames = new HashSet<XName>();

        foreach (var element in description.Elements())
        {
            RequireServiceBusElement(element);
            if (!childNames.Add(element.Name))
            {
                throw new XmlException($"Service Bus XML element '{description.Name.LocalName}' repeats '{element.Name.LocalName}'.");
            }

            switch (element.Name.LocalName)
            {
                case "LockDuration":
                    lockDuration = Duration(element, "$.Subscription.Properties.LockDuration");
                    break;
                case "DefaultMessageTimeToLive":
                    defaultTimeToLive = Duration(element, "$.Subscription.Properties.DefaultMessageTimeToLive");
                    break;
                case "DeadLetteringOnMessageExpiration":
                    deadLetterOnExpiration = XmlConvert.ToBoolean(element.Value);
                    break;
                case "RequiresSession":
                    requiresSession = XmlConvert.ToBoolean(element.Value);
                    break;
                case "MaxDeliveryCount":
                    maxDeliveryCount = PositiveInt(element, "$.Subscription.Properties.MaxDeliveryCount");
                    break;
                case "ForwardTo":
                    forwardTo = ForwardingTargetValue(element, "$.Subscription.Properties.ForwardTo");
                    break;
                case "ForwardDeadLetteredMessagesTo":
                    forwardDeadLetteredMessagesTo = ForwardingTargetValue(
                        element, "$.Subscription.Properties.ForwardDeadLetteredMessagesTo");
                    break;
                case "DefaultRuleDescription":
                    rules.Add(ParseRuleObject(element, sqlOptions, "$.Subscription.Rules[" + rules.Count + "]"));
                    break;
                case "DeadLetteringOnFilterEvaluationExceptions":
                    deadLetteringOnFilterEvaluationExceptions = XmlConvert.ToBoolean(element.Value);
                    break;
                case "EnableBatchedOperations":
                    enableBatchedOperations = XmlConvert.ToBoolean(element.Value);
                    break;
                case "Status":
                    status = MessagingStatusParser.ParseSubscription(element.Value);
                    break;
                case "UserMetadata":
                    userMetadata = element.Value;
                    break;
                case "AutoDeleteOnIdle":
                    var idleDuration = Duration(element, "$.Subscription.Properties.AutoDeleteOnIdle");
                    if (!AutoDeleteOnIdlePolicy.IsValid(idleDuration))
                    {
                        throw new ConfigurationParseException(
                            "must be at least 5 minutes (PT5M) or P10675199DT2H48M5.4775807S",
                            "$.Subscription.Properties.AutoDeleteOnIdle");
                    }

                    autoDeleteOnIdle = idleDuration;
                    break;
                case "AccessedAt":
                case "CreatedAt":
                case "MessageCount":
                case "SizeInBytes":
                case "UpdatedAt":
                case "CountDetails":
                case "EntityAvailabilityStatus":
                case "SkippedUpdate":
                    break;
                default:
                    throw Unsupported(element);
            }
        }

        return new SubscriptionConfiguration(name, new SubscriptionProperties(
            deadLetterOnExpiration,
            defaultTimeToLive,
            lockDuration,
            maxDeliveryCount,
            requiresSession,
            forwardDeadLetteredMessagesTo,
            forwardTo,
            status,
            userMetadata,
            enableBatchedOperations,
            deadLetteringOnFilterEvaluationExceptions,
            autoDeleteOnIdle), rules);
    }

    public static RuleConfiguration ParseRule(string atomXml)
        => ParseRule(atomXml, new SqlOptions());

    public static RuleConfiguration ParseRule(string atomXml, SqlOptions sqlOptions)
    {
        ArgumentNullException.ThrowIfNull(sqlOptions);
        var description = Description(atomXml, "RuleDescription");
        return ParseRuleObject(description, sqlOptions, "$.Rule");
    }

    private static RuleConfiguration ParseRuleObject(XElement description, SqlOptions sqlOptions, string path)
    {
        var name = RequiredChild(description, "Name").Value;
        RequireNonEmpty(name, $"{path}.Name");
        var filter = RequiredChild(description, "Filter");
        var type = XsiType(filter);
        var propertiesPath = $"{path}.Properties";
        RuleFilter ruleFilter;
        string? actionExpression = null;

        switch (type)
        {
            case "TrueFilter":
            case "FalseFilter":
                var expression = type == "TrueFilter" ? "1=1" : "1=0";
                OnlyChildren(filter, "SqlExpression", "Parameters", "CompatibilityLevel", "RequiresPreprocessing");
                if (filter.Element(ServiceBus + "SqlExpression") is { } constant && constant.Value != expression)
                {
                    throw Unsupported(filter);
                }

                EmptyParameters(filter);
                ExpectNoActionOrEmpty(description);

                ValidateSql(() => SqlFilter.Parse(expression, sqlOptions),
                    $"{propertiesPath}.SqlFilter.SqlExpression", "filter");
                ruleFilter = new SqlRuleFilter(expression);
                break;
            case "SqlFilter":
                OnlyChildren(filter, "SqlExpression", "Parameters", "CompatibilityLevel", "RequiresPreprocessing");
                EmptyParameters(filter);
                var sqlExpression = RequiredStringChild(filter, "SqlExpression",
                    $"{propertiesPath}.SqlFilter.SqlExpression");
                ValidateSql(() => SqlFilter.Parse(sqlExpression, sqlOptions),
                    $"{propertiesPath}.SqlFilter.SqlExpression", "filter");
                if (description.Element(ServiceBus + "Action") is { } sqlAction)
                {
                    var actionType = XsiType(sqlAction);
                    if (actionType == "EmptyRuleAction")
                    {
                        OnlyChildren(sqlAction);
                    }
                    else if (actionType == "SqlRuleAction")
                    {
                        OnlyChildren(sqlAction, "SqlExpression", "Parameters", "CompatibilityLevel", "RequiresPreprocessing");
                        EmptyParameters(sqlAction);
                        actionExpression = RequiredStringChild(sqlAction, "SqlExpression",
                            $"{propertiesPath}.Action.SqlExpression");
                        ValidateSql(() => SqlAction.Parse(actionExpression, sqlOptions),
                            $"{propertiesPath}.Action.SqlExpression", "action");
                    }
                    else
                    {
                        throw Unsupported(sqlAction);
                    }
                }

                ruleFilter = new SqlRuleFilter(sqlExpression);
                break;
            case "CorrelationFilter":
                ruleFilter = ParseCorrelationFilter(filter, $"{propertiesPath}.CorrelationFilter");
                ExpectNoActionOrEmpty(description);
                break;
            default:
                throw new NotSupportedException($"Service Bus rule filter '{type}' is not supported.");
        }

        OnlyChildren(description, "Filter", "Action", "Name", "CreatedAt");
        return new RuleConfiguration(name, ruleFilter, actionExpression);
    }

    private static void ExpectNoActionOrEmpty(XElement description)
    {
        if (description.Element(ServiceBus + "Action") is not { } action)
        {
            return;
        }

        if (XsiType(action) != "EmptyRuleAction")
        {
            throw Unsupported(action);
        }

        OnlyChildren(action);
    }

    private static CorrelationRuleFilter ParseCorrelationFilter(XElement filter, string path)
    {
        OnlyChildren(filter,
            "CorrelationId", "ContentType", "Label", "MessageId", "Properties", "ReplyTo",
            "ReplyToSessionId", "SessionId", "To");
        string? correlationId = null;
        string? contentType = null;
        string? label = null;
        string? messageId = null;
        string? replyTo = null;
        string? replyToSessionId = null;
        string? sessionId = null;
        string? to = null;
        IReadOnlyDictionary<string, JsonElement> properties = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var child in filter.Elements())
        {
            switch (child.Name.LocalName)
            {
                case "CorrelationId":
                    correlationId = child.Value;
                    break;
                case "ContentType":
                    contentType = child.Value;
                    break;
                case "Label":
                    label = child.Value;
                    break;
                case "MessageId":
                    messageId = child.Value;
                    break;
                case "ReplyTo":
                    replyTo = child.Value;
                    break;
                case "ReplyToSessionId":
                    replyToSessionId = child.Value;
                    break;
                case "SessionId":
                    sessionId = child.Value;
                    break;
                case "To":
                    to = child.Value;
                    break;
                case "Properties":
                    properties = ParseApplicationProperties(child, $"{path}.Properties");
                    break;
            }
        }

        return new CorrelationRuleFilter(correlationId, contentType, label, messageId, replyTo,
            replyToSessionId, sessionId, to, properties);
    }

    private static Dictionary<string, JsonElement> ParseApplicationProperties(XElement properties, string path)
    {
        var result = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var item in properties.Elements())
        {
            var key = RequiredChild(item, "Key").Value;
            var value = RequiredChild(item, "Value");
            OnlyChildren(item, "Key", "Value");
            var element = ScalarElement(ParseScalar(value), $"{path}.{key}");
            if (!result.TryAdd(key, element))
            {
                throw new FormatException($"Correlation property '{key}' occurs more than once.");
            }
        }
        return result;
    }

    private static JsonElement ScalarElement(object value, string path)
    {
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
                case byte number:
                    writer.WriteNumberValue(number);
                    break;
                case sbyte number:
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
                case decimal number:
                    writer.WriteNumberValue(number);
                    break;
                case float number:
                    writer.WriteNumberValue(number);
                    break;
                case double number:
                    writer.WriteNumberValue(number);
                    break;
                default:
                    throw new ConfigurationParseException("must be a non-null JSON scalar", path);
            }
        }

        using var document = JsonDocument.Parse(buffer.WrittenMemory);
        return document.RootElement.Clone();
    }

    private static object ParseScalar(XElement element)
    {
        var type = element.Attribute(Xsi + "type")?.Value;
        var localType = type?.Split(':').Last();
        var typeNamespace = type?.Contains(':') == true
            ? element.GetNamespaceOfPrefix(type.Split(':')[0])
            : null;
        if (type is not null && typeNamespace != Xsd)
        {
            throw Unsupported(element);
        }

        return localType switch
        {
            null or "string" => element.Value,
            "boolean" => XmlConvert.ToBoolean(element.Value),
            "byte" => XmlConvert.ToByte(element.Value),
            "short" => XmlConvert.ToInt16(element.Value),
            "int" => XmlConvert.ToInt32(element.Value),
            "long" => XmlConvert.ToInt64(element.Value),
            "unsignedByte" => XmlConvert.ToByte(element.Value),
            "unsignedShort" => XmlConvert.ToUInt16(element.Value),
            "unsignedInt" => XmlConvert.ToUInt32(element.Value),
            "unsignedLong" => XmlConvert.ToUInt64(element.Value),
            "decimal" => XmlConvert.ToDecimal(element.Value),
            "float" => Finite(XmlConvert.ToSingle(element.Value)),
            "double" => Finite(XmlConvert.ToDouble(element.Value)),
            _ => throw new NotSupportedException($"Correlation property type '{type}' is not supported.")
        };
    }

    private static TimeSpan Duration(XElement element, string path)
    {
        var duration = XmlConvert.ToTimeSpan(element.Value);
        return duration > TimeSpan.Zero
            ? duration
            : throw new ConfigurationParseException("must be greater than zero", path);
    }

    private static int PositiveInt(XElement element, string path)
    {
        var value = XmlConvert.ToInt32(element.Value);
        return value > 0
            ? value
            : throw new ConfigurationParseException("must be a positive 32-bit integer", path);
    }

    private static string? ForwardingTargetValue(XElement element, string path)
    {
        var target = ForwardingTarget.Parse(element.Value, out var error);
        return error is null ? target : throw new ConfigurationParseException(error, path);
    }

    private static string RequiredStringChild(XElement parent, string name, string path)
    {
        var value = RequiredChild(parent, name).Value;
        RequireNonEmpty(value, path);
        return value;
    }

    private static void RequireNonEmpty(string value, string path)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ConfigurationParseException("must be a non-empty string", path);
        }
    }

    private static void ValidateSql(Action parse, string path, string kind)
    {
        try
        {
            parse();
        }
        catch (SqlParseException exception)
        {
            throw new ConfigurationParseException($"invalid SQL {kind}: {exception.Message}", path, exception);
        }
    }

    private static float Finite(float value) =>
        float.IsFinite(value) ? value : throw new FormatException("Correlation property must be a finite number.");

    private static double Finite(double value) =>
        double.IsFinite(value) ? value : throw new FormatException("Correlation property must be a finite number.");

    private static XElement Description(string atomXml, string expectedName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(atomXml);
        using var reader = XmlReader.Create(new StringReader(atomXml), new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit,
            XmlResolver = null
        });
        var root = XDocument.Load(reader).Root;
        if (root?.Name != Atom + "entry")
        {
            throw new XmlException("Administration description must have an Atom entry root.");
        }

        var content = root.Element(Atom + "content");
        var description = content?.Elements().SingleOrDefault();
        if (description?.Name != ServiceBus + expectedName)
        {
            throw new XmlException($"Administration entry must contain a Service Bus {expectedName}.");
        }

        return description;
    }

    private static XElement RequiredChild(XElement parent, string name) =>
        parent.Elements(ServiceBus + name).SingleOrDefault()
        ?? throw new XmlException($"Service Bus XML element '{parent.Name.LocalName}' requires '{name}'.");

    private static string XsiType(XElement element)
    {
        var type = (string?)element.Attribute(Xsi + "type")
            ?? throw new XmlException($"Service Bus XML element '{element.Name.LocalName}' requires xsi:type.");
        var separator = type.IndexOf(':');
        var namespaceName = separator < 0
            ? element.GetDefaultNamespace()
            : element.GetNamespaceOfPrefix(type[..separator]);
        if (namespaceName != ServiceBus)
        {
            throw new NotSupportedException($"XML type '{type}' is not a Service Bus rule type.");
        }

        return separator < 0 ? type : type[(separator + 1)..];
    }

    private static void EmptyParameters(XElement parent)
    {
        var parameters = parent.Element(ServiceBus + "Parameters");
        if (parameters is not null && parameters.HasElements)
        {
            throw Unsupported(parameters);
        }
    }

    private static void OnlyChildren(XElement parent, params ReadOnlySpan<string> allowed)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var child in parent.Elements())
        {
            RequireServiceBusElement(child);
            if (!allowed.Contains(child.Name.LocalName, StringComparer.Ordinal))
            {
                throw Unsupported(child);
            }

            if (!seen.Add(child.Name.LocalName))
            {
                throw new XmlException($"Service Bus XML element '{parent.Name.LocalName}' repeats '{child.Name.LocalName}'.");
            }
        }
    }

    private static void RequireServiceBusElement(XElement element)
    {
        if (element.Name.Namespace != ServiceBus)
        {
            throw new NotSupportedException($"XML element '{element.Name}' is not in the Service Bus namespace.");
        }
    }

    private static NotSupportedException Unsupported(XElement element) =>
        new($"Service Bus XML feature '{element.Name.LocalName}' is not supported.");
}
