using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Administration;

internal sealed record TopicMetadata(
    string Name,
    string DescriptionXml,
    TopicConfiguration Configuration,
    bool IsConfigurationOwned);

internal enum TopicMutationResult
{
    Success,
    AlreadyExists,
    NotFound,
    ConfigurationOwned
}

internal static class TopicMetadataOptionsMapper
{
    private static readonly XNamespace ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    public static TopicMetadata FromConfiguration(TopicConfiguration topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        ArgumentNullException.ThrowIfNull(topic.Properties);

        return new TopicMetadata(
            topic.Name,
            Description(topic.Properties),
            topic,
            IsConfigurationOwned: true);
    }

    public static TopicMetadata FromDescription(string name, XElement description)
    {
        if (description.Name != ServiceBusNamespace + "TopicDescription")
        {
            throw new XmlException("Topic metadata must have a Service Bus TopicDescription root.");
        }

        var properties = new TopicProperties(
            Duration(description, "DefaultMessageTimeToLive"),
            Duration(description, "DuplicateDetectionHistoryTimeWindow"),
            Boolean(description, "RequiresDuplicateDetection"),
            Status(description),
            Duration(description, "AutoDeleteOnIdle"),
            Boolean(description, "EnablePartitioning"));
        if (properties.DefaultMessageTimeToLive is { } ttl && ttl <= TimeSpan.Zero ||
            properties.DuplicateDetectionHistoryTimeWindow is { } window && window <= TimeSpan.Zero)
        {
            throw new FormatException("Topic durations must be positive.");
        }

        if (properties.AutoDeleteOnIdle is { } idle && !AutoDeleteOnIdlePolicy.IsValid(idle))
        {
            throw new FormatException("AutoDeleteOnIdle must be at least 5 minutes or TimeSpan.MaxValue.");
        }

        return new TopicMetadata(
            name,
            description.ToString(SaveOptions.DisableFormatting),
            new TopicConfiguration(name, properties, []),
            IsConfigurationOwned: false);
    }

    private static string Description(TopicProperties properties)
    {
        var elements = new List<XElement>();
        if (properties.DefaultMessageTimeToLive is { } ttl)
        {
            elements.Add(new XElement(ServiceBusNamespace + "DefaultMessageTimeToLive", XmlConvert.ToString(ttl)));
        }

        if (properties.RequiresDuplicateDetection is { } duplicateDetection)
        {
            elements.Add(new XElement(ServiceBusNamespace + "RequiresDuplicateDetection", XmlConvert.ToString(duplicateDetection)));
        }

        if (properties.DuplicateDetectionHistoryTimeWindow is { } window)
        {
            elements.Add(new XElement(ServiceBusNamespace + "DuplicateDetectionHistoryTimeWindow", XmlConvert.ToString(window)));
        }

        if (properties.AutoDeleteOnIdle is { } idle)
        {
            elements.Add(new XElement(ServiceBusNamespace + "AutoDeleteOnIdle", XmlConvert.ToString(idle)));
        }

        if (properties.EnablePartitioning is { } partitioning)
        {
            elements.Add(new XElement(ServiceBusNamespace + "EnablePartitioning", XmlConvert.ToString(partitioning)));
        }

        elements.Add(new XElement(ServiceBusNamespace + "Status", properties.Status));
        return new XElement(ServiceBusNamespace + "TopicDescription", elements).ToString(SaveOptions.DisableFormatting);
    }

    private static TimeSpan? Duration(XElement root, string name) =>
        root.Element(ServiceBusNamespace + name) is { } element
            ? XmlConvert.ToTimeSpan(element.Value)
            : null;

    private static bool? Boolean(XElement root, string name) =>
        root.Element(ServiceBusNamespace + name) is { } element
            ? XmlConvert.ToBoolean(element.Value)
            : null;

    private static MessagingStatus Status(XElement root) =>
        root.Element(ServiceBusNamespace + "Status") is { } element
            ? MessagingStatusParser.ParseTopic(element.Value)
            : MessagingStatus.Active;
}
