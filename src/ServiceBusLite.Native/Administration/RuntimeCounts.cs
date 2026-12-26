using System.Xml;
using System.Xml.Linq;

namespace ServiceBusLite.Administration;

internal readonly record struct RuntimeCounts(int Main, int Dead, int Scheduled)
{
    private static readonly XNamespace CountDetailsNamespace =
        "http://schemas.microsoft.com/netservices/2011/06/servicebus";

    // Project committed depth into the response only. Never trust counters
    // echoed in a PUT or persist a snapshot as part of the entity settings.
    internal XElement Apply(XElement description, DateTimeOffset timestamp, DateTimeOffset? accessedAt = null)
    {
        var ns = QueueMetadataStore.ServiceBusNamespace;
        description.Elements(ns + "MessageCount").Remove();
        description.Elements(ns + "CountDetails").Remove();
        description.Elements(ns + "SizeInBytes").Remove();
        description.Elements(ns + "CreatedAt").Remove();
        description.Elements(ns + "UpdatedAt").Remove();
        description.Elements(ns + "AccessedAt").Remove();
        // SDKs expect the count elements in the 2011/06 namespace under a prefix
        // (the JS SDK resolves CountDetails children by the declared prefix) while
        // the CountDetails container itself stays in the entity description namespace.
        description.Add(
            new XElement(ns + "SizeInBytes", 0),
            new XElement(ns + "MessageCount", (long)Main + Dead),
            new XElement(ns + "CountDetails",
                new XAttribute(XNamespace.Xmlns + "d2p1", CountDetailsNamespace),
                new XElement(CountDetailsNamespace + "ActiveMessageCount", Main - Scheduled),
                new XElement(CountDetailsNamespace + "DeadLetterMessageCount", Dead),
                new XElement(CountDetailsNamespace + "ScheduledMessageCount", Scheduled),
                new XElement(CountDetailsNamespace + "TransferMessageCount", 0),
                new XElement(CountDetailsNamespace + "TransferDeadLetterMessageCount", 0)),
            new XElement(ns + "CreatedAt", AtomFeed.Timestamp(timestamp)),
            new XElement(ns + "UpdatedAt", AtomFeed.Timestamp(timestamp)),
            new XElement(ns + "AccessedAt", AtomFeed.Timestamp(accessedAt ?? timestamp)));
        return description;
    }
}

internal readonly record struct EntityRuntimeState(int Main, int Dead, int Scheduled, bool HasActiveLinks)
{
    internal bool IsEmpty => Main == 0 && Dead == 0 && Scheduled == 0;
}
