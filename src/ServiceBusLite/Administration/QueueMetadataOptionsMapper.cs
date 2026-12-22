using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Administration;

internal static class QueueMetadataOptionsMapper
{
    private static readonly XNamespace ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    internal static QueueOptions Parse(string descriptionXml)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptionXml);

        using var reader = XmlReader.Create(new StringReader(descriptionXml), new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit,
            XmlResolver = null
        });
        var root = XDocument.Load(reader, LoadOptions.None).Root;
        return Parse(root);
    }

    internal static QueueOptions Parse(XElement? root)
    {
        if (root is null || root.Name != ServiceBusNamespace + "QueueDescription")
            throw new XmlException("Queue metadata must have a Service Bus QueueDescription root.");

        var defaults = new QueueOptions();
        var options = new QueueOptions
        {
            DefaultTimeToLive = Duration(root, "DefaultMessageTimeToLive") ?? defaults.DefaultTimeToLive,
            LockDuration = Duration(root, "LockDuration") ?? defaults.LockDuration,
            MaxDeliveryCount = Integer(root, "MaxDeliveryCount") ?? defaults.MaxDeliveryCount,
            DeadLetterOnExpiration = Boolean(root, "DeadLetteringOnMessageExpiration") ?? defaults.DeadLetterOnExpiration,
            RequiresDuplicateDetection = Boolean(root, "RequiresDuplicateDetection") ?? defaults.RequiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = Duration(root, "DuplicateDetectionHistoryTimeWindow") ??
                defaults.DuplicateDetectionHistoryTimeWindow,
            Status = Status(root)
        };
        if (options.LockDuration <= TimeSpan.Zero || options.DefaultTimeToLive <= TimeSpan.Zero ||
            options.MaxDeliveryCount <= 0 || options.DuplicateDetectionHistoryTimeWindow <= TimeSpan.Zero)
            throw new FormatException("Queue durations and maximum delivery count must be positive.");
        return options;
    }

    private static TimeSpan? Duration(XElement root, string name) =>
        root.Element(ServiceBusNamespace + name) is { } element
            ? XmlConvert.ToTimeSpan(element.Value)
            : null;

    private static int? Integer(XElement root, string name) =>
        root.Element(ServiceBusNamespace + name) is { } element
            ? XmlConvert.ToInt32(element.Value)
            : null;

    private static bool? Boolean(XElement root, string name) =>
        root.Element(ServiceBusNamespace + name) is { } element
            ? XmlConvert.ToBoolean(element.Value)
            : null;

    private static MessagingStatus Status(XElement root) =>
        root.Element(ServiceBusNamespace + "Status") is { } element
            ? MessagingStatusParser.ParseQueue(element.Value)
            : MessagingStatus.Active;
}
