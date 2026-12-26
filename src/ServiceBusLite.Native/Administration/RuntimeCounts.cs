using System.Xml.Linq;

namespace ServiceBusLite.Administration;

internal readonly record struct RuntimeCounts(int Main, int Dead, int Scheduled)
{
    // Project committed depth into the response only. Never trust counters
    // echoed in a PUT or persist a snapshot as part of the entity settings.
    internal XElement Apply(XElement description)
    {
        var ns = QueueMetadataStore.ServiceBusNamespace;
        description.Elements(ns + "MessageCount").Remove();
        description.Elements(ns + "CountDetails").Remove();
        description.Add(
            new XElement(ns + "MessageCount", (long)Main + Dead),
            new XElement(ns + "CountDetails",
                new XElement(ns + "ActiveMessageCount", Main - Scheduled),
                new XElement(ns + "DeadLetterMessageCount", Dead),
                new XElement(ns + "ScheduledMessageCount", Scheduled)));
        return description;
    }
}

internal readonly record struct EntityRuntimeState(int Main, int Dead, int Scheduled, bool HasActiveLinks)
{
    internal bool IsEmpty => Main == 0 && Dead == 0 && Scheduled == 0;
}
