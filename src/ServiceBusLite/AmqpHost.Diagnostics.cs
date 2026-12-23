
using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite;
public sealed partial class AmqpHost
{
    /// <summary>
    /// Bounded, metadata-only history for this host lifetime. Order by cursor within a broker,
    /// not by wall clock. Check Gap for disabled, cleared or evicted events and BrokerChanged
    /// for restarts. Recovered messages get new identities without a synthetic publish.
    /// </summary>
    public DiagnosticHistory History { get; }
}
