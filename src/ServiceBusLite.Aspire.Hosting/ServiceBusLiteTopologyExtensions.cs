using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>System fields and scalar application properties matched by a correlation rule.</summary>
public sealed record ServiceBusLiteCorrelationFilter(
    string? CorrelationId = null, string? ContentType = null, string? Label = null,
    string? MessageId = null, string? ReplyTo = null, string? ReplyToSessionId = null,
    string? SessionId = null, string? To = null, IReadOnlyDictionary<string, object>? Properties = null);

/// <summary>Declares startup entities or supplies an existing Config.json to ServiceBus Lite.</summary>
public static class ServiceBusLiteTopologyExtensions
{
    private const string ConfigPath = "/app/Config.json";
    private static readonly JsonSerializerOptions JsonOptions = new() { DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull };

    /// <summary>Seeds a queue. Existing stored queue settings take precedence on restart.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteQueueResource> AddQueue(
        this IResourceBuilder<ServiceBusLiteResource> builder, string name,
        int? maxDeliveryCount = null, TimeSpan? lockDuration = null, TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null)
    {
        var properties = DeliveryProperties(maxDeliveryCount, lockDuration, defaultMessageTimeToLive, deadLetteringOnMessageExpiration);
        var config = Declare(builder, name);
        var queue = builder.ApplicationBuilder.AddResource(new ServiceBusLiteQueueResource(builder.Resource, name));
        config.Queues.Add(new { Name = name, Properties = properties });
        return queue;
    }

    /// <summary>Declares a configuration-owned topic.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteTopicResource> AddTopic(
        this IResourceBuilder<ServiceBusLiteResource> builder, string name, TimeSpan? defaultMessageTimeToLive = null)
    {
        var properties = new { DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive) };
        var config = Declare(builder, name);
        var topic = builder.ApplicationBuilder.AddResource(new ServiceBusLiteTopicResource(builder.Resource, name));
        config.Topics.Add(new { Name = name, Properties = properties, Subscriptions = topic.Resource.Subscriptions.Values });
        return topic;
    }

    /// <summary>Declares a subscription. Omitting rules gives the broker's default match-all rule.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> AddSubscription(
        this IResourceBuilder<ServiceBusLiteTopicResource> builder, string name,
        int? maxDeliveryCount = null, TimeSpan? lockDuration = null, TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null)
    {
        ValidateName(name);
        var properties = DeliveryProperties(maxDeliveryCount, lockDuration, defaultMessageTimeToLive, deadLetteringOnMessageExpiration);
        var sub = new ServiceBusLiteSubscriptionResource(builder.Resource, name);
        builder.Resource.Subscriptions.Add(name, new { Name = name, Properties = properties, Rules = sub.Rules.Values });
        return builder.ApplicationBuilder.AddResource(sub);
    }

    /// <summary>Adds a SQL rule. The broker parses the predicate and optional action before readiness.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithSqlRule(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder, string name, string expression, string? action = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(expression);
        if (action is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(action);
        }

        var properties = new
        {
            FilterType = "Sql",
            SqlFilter = new { SqlExpression = expression },
            Action = action is null ? null : new { SqlExpression = action }
        };
        builder.Resource.Rules.Add(name, new { Name = name, Properties = properties });
        return builder;
    }

    /// <summary>Adds a correlation rule, capturing its application properties at declaration time.</summary>
    [AspireExportIgnore(Reason = "The typed filter carries heterogeneous .NET application properties.")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithCorrelationRule(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder, string name, ServiceBusLiteCorrelationFilter filter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(filter);
        var snapshot = JsonSerializer.SerializeToElement(filter, JsonOptions);
        if (snapshot.TryGetProperty("Properties", out var fields) && fields.EnumerateObject().Any(p =>
                p.Value.ValueKind is JsonValueKind.Null or JsonValueKind.Object or JsonValueKind.Array))
        {
            throw new ArgumentException("Correlation properties must be non-null JSON scalars.", nameof(filter));
        }

        var properties = new { FilterType = "Correlation", CorrelationFilter = snapshot };
        builder.Resource.Rules.Add(name, new { Name = name, Properties = properties });
        return builder;
    }

    /// <summary>Mounts a single, read-only config file. Relative paths use the AppHost directory.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithConfigFile(
        this IResourceBuilder<ServiceBusLiteResource> builder, string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (builder.Resource.Annotations.OfType<Configuration>().Any())
        {
            throw ConflictingSources();
        }

        var fullPath = Path.GetFullPath(path, builder.ApplicationBuilder.AppHostDirectory);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException("ServiceBus Lite configuration file not found.", fullPath);
        }

        return builder.WithAnnotation(new Configuration(usesFile: true))
            .WithBindMount(fullPath, ConfigPath, isReadOnly: true)
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ConfigPath);
    }

    private static Configuration Declare(IResourceBuilder<ServiceBusLiteResource> builder, string name)
    {
        ValidateName(name);
        var config = builder.Resource.Annotations.OfType<Configuration>().SingleOrDefault();
        if (config is null)
        {
            config = new Configuration(usesFile: false);
            builder.WithAnnotation(config)
                .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ConfigPath)
                .WithContainerFiles("/app", (_, _) => Task.FromResult<IEnumerable<ContainerFileSystemItem>>(
                    [new ContainerFile { Name = "Config.json", Contents = config.Serialize(builder.Resource.Name) }]));
        }
        if (config.UsesFile)
        {
            throw ConflictingSources();
        }

        if (!config.Names.Add(name))
        {
            throw new ArgumentException($"A queue or topic named '{name}' already exists.", nameof(name));
        }

        return config;
    }

    private static InvalidOperationException ConflictingSources() =>
        new("Use either one WithConfigFile call or fluent ServiceBus Lite declarations per broker.");

    private static void ValidateName(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (name.StartsWith('$') || name.Equals("health", StringComparison.OrdinalIgnoreCase) ||
            name.Any(c => c is '/' or '\\' || char.IsControl(c) || char.IsWhiteSpace(c)))
        {
            throw new ArgumentException("Invalid ServiceBus Lite entity name.", nameof(name));
        }
    }

    private static object DeliveryProperties(int? maxDeliveryCount, TimeSpan? lockDuration, TimeSpan? defaultMessageTimeToLive,
        bool? deadLetteringOnMessageExpiration)
    {
        if (maxDeliveryCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxDeliveryCount));
        }

        return new
        {
            MaxDeliveryCount = maxDeliveryCount,
            LockDuration = Duration(lockDuration),
            DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive),
            DeadLetteringOnMessageExpiration = deadLetteringOnMessageExpiration
        };
    }

    private static string? Duration(TimeSpan? value)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(value), "Duration must be positive.");
        }

        return value is null ? null : XmlConvert.ToString(value.Value);
    }

    private sealed class Configuration(bool usesFile) : IResourceAnnotation
    {
        public bool UsesFile => usesFile;
        // IDE0028 suggests [with(...)], which requires C# 15 and cannot compile for net10.0.
#pragma warning disable IDE0028
        public HashSet<string> Names { get; } = new(StringComparer.OrdinalIgnoreCase);
#pragma warning restore IDE0028
        public List<object> Queues { get; } = [];
        public List<object> Topics { get; } = [];

        public string Serialize(string name) => JsonSerializer.Serialize(new
        {
            UserConfig = new { Namespaces = new[] { new { Name = name, Queues, Topics } } }
        }, JsonOptions);
    }
}
