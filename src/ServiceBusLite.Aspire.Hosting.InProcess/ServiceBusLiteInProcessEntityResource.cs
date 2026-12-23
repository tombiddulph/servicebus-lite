using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace Aspire.Hosting.ApplicationModel;

internal interface IServiceBusLiteInProcessChild
{
    ServiceBusLiteInProcessResource Broker { get; }
}

/// <summary>A configured entity belonging to an in-process ServiceBus Lite broker.</summary>
public abstract partial class ServiceBusLiteInProcessEntityResource<TParent>
    : Resource, IResourceWithParent<TParent>, IResourceWithConnectionString, IResourceWithWaitSupport, IServiceBusLiteInProcessChild
    where TParent : IResource
{
    internal ServiceBusLiteInProcessEntityResource(TParent parent, ServiceBusLiteInProcessResource broker, string name, string path)
        : base(ResourceName(broker.Name, path))
    {
        Parent = parent;
        Broker = broker;
        EntityName = name;
        EntityPath = path;
    }

    /// <summary>The enclosing broker or topic.</summary>
    public TParent Parent { get; }

    /// <summary>The in-process broker hosting this entity.</summary>
    public ServiceBusLiteInProcessResource Broker { get; }

    /// <summary>The original, unqualified entity name used by the SDK.</summary>
    public string EntityName { get; }

    /// <summary>The AMQP path, including the topic for subscriptions.</summary>
    public string EntityPath { get; }

    /// <inheritdoc/>
    public ReferenceExpression ConnectionStringExpression => Broker.ConnectionStringExpression;

    /// <inheritdoc/>
    public IEnumerable<KeyValuePair<string, ReferenceExpression>> GetConnectionProperties() =>
    [
        .. Broker.GetConnectionProperties(),
        new("ENTITY_NAME", ReferenceExpression.Create($"{EntityName}")),
        new("ENTITY_PATH", ReferenceExpression.Create($"{EntityPath}"))
    ];

    private static string ResourceName(string broker, string path)
    {
        var label = InvalidLabelCharacters().Replace($"{broker}-{path}", "-");
        label = label[..Math.Min(42, label.Length)].TrimEnd('-');
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{broker}/{path}"));
        return $"sbl-{label}-{Convert.ToHexStringLower(hash.AsSpan(0, 8))}";
    }

    [GeneratedRegex("[^A-Za-z0-9]+")]
    private static partial Regex InvalidLabelCharacters();
}

/// <summary>A queue declared at startup on an in-process ServiceBus Lite broker.</summary>
public sealed class ServiceBusLiteInProcessQueueResource : ServiceBusLiteInProcessEntityResource<ServiceBusLiteInProcessResource>
{
    internal ServiceBusLiteInProcessQueueResource(ServiceBusLiteInProcessResource broker, string name)
        : base(broker, broker, name, name)
    {
    }
}

/// <summary>A topic declared at startup on an in-process ServiceBus Lite broker.</summary>
public sealed class ServiceBusLiteInProcessTopicResource : ServiceBusLiteInProcessEntityResource<ServiceBusLiteInProcessResource>
{
    internal ServiceBusLiteInProcessTopicResource(ServiceBusLiteInProcessResource broker, string name)
        : base(broker, broker, name, name)
    {
    }

    internal Dictionary<string, object> Subscriptions { get; } = [with(StringComparer.OrdinalIgnoreCase)];
}

/// <summary>A subscription declared at startup on an in-process ServiceBus Lite topic.</summary>
public sealed class ServiceBusLiteInProcessSubscriptionResource : ServiceBusLiteInProcessEntityResource<ServiceBusLiteInProcessTopicResource>
{
    internal ServiceBusLiteInProcessSubscriptionResource(ServiceBusLiteInProcessTopicResource topic, string name)
        : base(topic, topic.Broker, name, $"{topic.EntityName}/Subscriptions/{name}")
    {
    }

    internal Dictionary<string, object> Rules { get; } = [with(StringComparer.OrdinalIgnoreCase)];
}
