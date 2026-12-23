using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace Aspire.Hosting.ApplicationModel;

/// <summary>A configured entity that uses its broker's namespace connection strings.</summary>
public abstract partial class ServiceBusLiteEntityResource<TParent> : Resource, IResourceWithParent<TParent>, IResourceWithConnectionString
    where TParent : IResource
{
    internal ServiceBusLiteEntityResource(
        TParent parent,
        IServiceBusLiteBrokerResource broker,
        string name,
        string path,
        string? resourceName = null)
        : base(ValidateResourceName(resourceName) ?? ResourceName(broker.Name, path))
    {
        Parent = parent;
        Broker = broker;
        EntityName = name;
        EntityPath = path;
    }

    /// <summary>The enclosing broker or topic.</summary>
    public TParent Parent { get; }

    /// <summary>The broker to wait for before starting a consumer.</summary>
    public IServiceBusLiteBrokerResource Broker { get; }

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

    private static string? ValidateResourceName(string? resourceName)
    {
        if (resourceName is null)
        {
            return null;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        return resourceName;
    }

    private static string ResourceName(string broker, string path)
    {
        // Keep a readable prefix; punctuation, truncation and component boundaries must not alias.
        var label = InvalidLabelCharacters().Replace($"{broker}-{path}", "-");
        label = label[..Math.Min(42, label.Length)].TrimEnd('-');
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{broker}/{path}"));
        return $"sbl-{label}-{Convert.ToHexStringLower(hash.AsSpan(0, 8))}";
    }

    [GeneratedRegex("[^A-Za-z0-9]+")]
    private static partial Regex InvalidLabelCharacters();
}

/// <summary>A queue declared at broker startup.</summary>
public sealed class ServiceBusLiteQueueResource : ServiceBusLiteEntityResource<IServiceBusLiteBrokerResource>
{
    internal ServiceBusLiteQueueResource(IServiceBusLiteBrokerResource broker, string name, string? resourceName = null)
        : base(broker, broker, name, name, resourceName) { }
}

/// <summary>A configured topic and its subscriptions.</summary>
public sealed class ServiceBusLiteTopicResource : ServiceBusLiteEntityResource<IServiceBusLiteBrokerResource>
{
    internal ServiceBusLiteTopicResource(IServiceBusLiteBrokerResource broker, string name, string? resourceName = null)
        : base(broker, broker, name, name, resourceName) { }

    // IDE0028 suggests [with(...)], which requires C# 15 and cannot compile for net10.0.
#pragma warning disable IDE0028
    internal Dictionary<string, object> Subscriptions { get; } = new(StringComparer.OrdinalIgnoreCase);
#pragma warning restore IDE0028
}

/// <summary>A configured subscription and its routing rules.</summary>
public sealed class ServiceBusLiteSubscriptionResource : ServiceBusLiteEntityResource<ServiceBusLiteTopicResource>
{
    internal ServiceBusLiteSubscriptionResource(ServiceBusLiteTopicResource topic, string name, string? resourceName = null)
        : base(topic, topic.Broker, name, $"{topic.EntityName}/Subscriptions/{name}", resourceName) { }

#pragma warning disable IDE0028
    internal Dictionary<string, object> Rules { get; } = new(StringComparer.OrdinalIgnoreCase);
#pragma warning restore IDE0028
}
