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
        {
            throw new XmlException("Queue metadata must have a Service Bus QueueDescription root.");
        }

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
            RequiresSession = Boolean(root, "RequiresSession") ?? defaults.RequiresSession,
            Status = Status(root),
            ForwardTo = Forwarding(root, "ForwardTo"),
            ForwardDeadLetteredMessagesTo = Forwarding(root, "ForwardDeadLetteredMessagesTo"),
            AutoDeleteOnIdle = Duration(root, "AutoDeleteOnIdle") ?? defaults.AutoDeleteOnIdle,
            EnablePartitioning = Boolean(root, "EnablePartitioning") ?? defaults.EnablePartitioning
        };
        if (options.LockDuration <= TimeSpan.Zero || options.DefaultTimeToLive <= TimeSpan.Zero ||
            options.MaxDeliveryCount <= 0 || options.DuplicateDetectionHistoryTimeWindow <= TimeSpan.Zero)
        {
            throw new FormatException("Queue durations and maximum delivery count must be positive.");
        }

        if (!AutoDeleteOnIdlePolicy.IsValid(options.AutoDeleteOnIdle))
        {
            throw new FormatException("AutoDeleteOnIdle must be at least 5 minutes or TimeSpan.MaxValue.");
        }

        return options;
    }

    internal static bool IsPartitioned(string? descriptionXml)
    {
        if (string.IsNullOrWhiteSpace(descriptionXml))
        {
            return false;
        }

        try
        {
            using var reader = XmlReader.Create(new StringReader(descriptionXml), new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null
            });
            return XDocument.Load(reader, LoadOptions.None).Root is { } root &&
                (Boolean(root, "EnablePartitioning") ?? false);
        }
        catch (XmlException)
        {
            return false;
        }
    }

    internal static void NormalizeForwarding(XElement root, QueueOptions options)
    {
        foreach (var (name, value) in new[]
                 {
                     ("ForwardTo", options.ForwardTo),
                     ("ForwardDeadLetteredMessagesTo", options.ForwardDeadLetteredMessagesTo)
                 })
        {
            var field = ServiceBusNamespace + name;
            var element = root.Element(field);
            if (value is null)
            {
                element?.Remove();
                continue;
            }
            if (element is null)
            {
                root.Add(new XElement(field, value));
            }
            else
            {
                element.Value = value;
            }
        }
    }

    private static string? Forwarding(XElement root, string name)
    {
        var value = root.Element(ServiceBusNamespace + name)?.Value;
        var target = ForwardingTarget.Parse(value, out var error);
        if (error is not null)
        {
            throw new FormatException($"Invalid {name}: {error}");
        }

        return target;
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
