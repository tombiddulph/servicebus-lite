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
        var properties = new Dictionary<string, object?>();
        var rules = new List<Dictionary<string, object?>>();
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
                case "DefaultMessageTimeToLive":
                    properties[element.Name.LocalName] = XmlConvert.ToString(XmlConvert.ToTimeSpan(element.Value));
                    break;
                case "DeadLetteringOnMessageExpiration":
                case "RequiresSession":
                    properties[element.Name.LocalName] = XmlConvert.ToBoolean(element.Value);
                    break;
                case "MaxDeliveryCount":
                    properties[element.Name.LocalName] = XmlConvert.ToInt32(element.Value);
                    break;
                case "ForwardTo":
                case "ForwardDeadLetteredMessagesTo":
                    properties[element.Name.LocalName] = element.Value;
                    break;
                case "DefaultRuleDescription":
                    rules.Add(ParseRuleObject(element));
                    break;
                case "DeadLetteringOnFilterEvaluationExceptions":
                    if (!XmlConvert.ToBoolean(element.Value))
                    {
                        throw Unsupported(element);
                    }

                    break;
                case "EnableBatchedOperations":
                    if (!XmlConvert.ToBoolean(element.Value))
                    {
                        throw Unsupported(element);
                    }

                    break;
                case "Status":
                    properties[element.Name.LocalName] =
                        MessagingStatusParser.ParseSubscription(element.Value).ToString();
                    break;
                case "UserMetadata":
                    if (element.Value.Length != 0)
                    {
                        throw Unsupported(element);
                    }

                    break;
                case "AutoDeleteOnIdle":
                    if (XmlConvert.ToTimeSpan(element.Value) != TimeSpan.MaxValue)
                    {
                        throw Unsupported(element);
                    }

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

        var model = new Dictionary<string, object?>
        {
            ["Name"] = name,
            ["Properties"] = properties,
            ["Rules"] = rules
        };
        using var json = JsonDocument.Parse(JsonSerializer.Serialize(model));
        return ConfigJsonParser.ParseSubscriptionElement(json.RootElement, sqlOptions);
    }

    public static RuleConfiguration ParseRule(string atomXml)
        => ParseRule(atomXml, new SqlOptions());

    public static RuleConfiguration ParseRule(string atomXml, SqlOptions sqlOptions)
    {
        ArgumentNullException.ThrowIfNull(sqlOptions);
        var description = Description(atomXml, "RuleDescription");
        var rule = ParseRuleObject(description);
        using var json = JsonDocument.Parse(JsonSerializer.Serialize(rule));
        return ConfigJsonParser.ParseRuleElement(json.RootElement, sqlOptions);
    }

    private static Dictionary<string, object?> ParseRuleObject(XElement description)
    {
        var name = RequiredChild(description, "Name").Value;
        var filter = RequiredChild(description, "Filter");
        var type = XsiType(filter);
        var properties = new Dictionary<string, object?>();

        switch (type)
        {
            case "TrueFilter":
            case "FalseFilter":
                var expression = type == "TrueFilter" ? "1=1" : "1=0";
                OnlyChildren(filter, "SqlExpression", "Parameters");
                if (filter.Element(ServiceBus + "SqlExpression") is { } constant && constant.Value != expression)
                {
                    throw Unsupported(filter);
                }

                EmptyParameters(filter);
                properties["FilterType"] = "Sql";
                properties["SqlFilter"] = new { SqlExpression = expression };
                if (description.Element(ServiceBus + "Action") is not null)
                {
                    throw Unsupported(description.Element(ServiceBus + "Action")!);
                }

                break;
            case "SqlFilter":
                OnlyChildren(filter, "SqlExpression", "Parameters");
                EmptyParameters(filter);
                properties["FilterType"] = "Sql";
                properties["SqlFilter"] = new { SqlExpression = RequiredChild(filter, "SqlExpression").Value };
                if (description.Element(ServiceBus + "Action") is { } sqlAction)
                {
                    if (XsiType(sqlAction) != "SqlRuleAction")
                    {
                        throw Unsupported(sqlAction);
                    }

                    OnlyChildren(sqlAction, "SqlExpression", "Parameters");
                    EmptyParameters(sqlAction);
                    properties["Action"] = new { SqlExpression = RequiredChild(sqlAction, "SqlExpression").Value };
                }
                break;
            case "CorrelationFilter":
                properties["FilterType"] = "Correlation";
                properties["CorrelationFilter"] = ParseCorrelationFilter(filter);
                if (description.Element(ServiceBus + "Action") is not null)
                {
                    throw Unsupported(description.Element(ServiceBus + "Action")!);
                }

                break;
            default:
                throw new NotSupportedException($"Service Bus rule filter '{type}' is not supported.");
        }

        OnlyChildren(description, "Filter", "Action", "Name");
        return new Dictionary<string, object?> { ["Name"] = name, ["Properties"] = properties };
    }

    private static Dictionary<string, object?> ParseCorrelationFilter(XElement filter)
    {
        OnlyChildren(filter,
            "CorrelationId", "ContentType", "Label", "MessageId", "Properties", "ReplyTo",
            "ReplyToSessionId", "SessionId", "To");
        var result = new Dictionary<string, object?>();
        foreach (var child in filter.Elements())
        {
            switch (child.Name.LocalName)
            {
                case "CorrelationId":
                case "ContentType":
                case "Label":
                case "MessageId":
                case "ReplyTo":
                case "ReplyToSessionId":
                case "SessionId":
                case "To":
                    result[child.Name.LocalName] = child.Value;
                    break;
                case "Properties":
                    result["Properties"] = ParseApplicationProperties(child);
                    break;
            }
        }

        return result;
    }

    private static Dictionary<string, object?> ParseApplicationProperties(XElement properties)
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var item in properties.Elements())
        {
            var key = RequiredChild(item, "Key").Value;
            var value = RequiredChild(item, "Value");
            OnlyChildren(item, "Key", "Value");
            if (!result.TryAdd(key, ParseScalar(value)))
            {
                throw new FormatException($"Correlation property '{key}' occurs more than once.");
            }
        }
        return result;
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
