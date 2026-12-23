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
    internal const string ToolConfigFileName = "Config.json";
    private const string ContainerConfigPath = "/app/Config.json";
    private static readonly JsonSerializerOptions JsonOptions = new() { DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull };

    /// <summary>Seeds a queue on a container broker. Existing stored queue settings take precedence on restart.</summary>
    /// <param name="builder">The container broker resource builder.</param>
    /// <param name="name">The queue name.</param>
    /// <param name="maxDeliveryCount">Maximum delivery attempts before dead-lettering.</param>
    /// <param name="lockDuration">Message peek-lock duration.</param>
    /// <param name="defaultMessageTimeToLive">Default message time-to-live.</param>
    /// <param name="deadLetteringOnMessageExpiration">Whether expired messages move to the dead-letter subqueue.</param>
    /// <param name="requiresSession">Whether the queue requires sessions.</param>
    /// <param name="requiresDuplicateDetection">Whether duplicate detection is enabled.</param>
    /// <param name="duplicateDetectionHistoryTimeWindow">Duplicate detection history window.</param>
    /// <param name="forwardTo">Optional target entity name to forward messages to.</param>
    /// <param name="forwardDeadLetteredMessagesTo">Optional target entity name to forward dead-lettered messages to.</param>
    /// <param name="status">Initial entity status (<c>Active</c>, <c>Disabled</c>, <c>SendDisabled</c>, or <c>ReceiveDisabled</c>).</param>
    /// <param name="resourceName">Optional explicit Aspire resource name instead of the generated hash name.</param>
    /// <returns>The queue resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteQueueResource> AddQueue(
        this IResourceBuilder<ServiceBusLiteResource> builder, string name,
        int? maxDeliveryCount = null, TimeSpan? lockDuration = null, TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null, bool? requiresSession = null,
        bool? requiresDuplicateDetection = null, TimeSpan? duplicateDetectionHistoryTimeWindow = null,
        string? forwardTo = null, string? forwardDeadLetteredMessagesTo = null,
        string? status = null, string? resourceName = null)
        => AddQueueCore(builder, name, maxDeliveryCount, lockDuration, defaultMessageTimeToLive,
            deadLetteringOnMessageExpiration, requiresSession, requiresDuplicateDetection,
            duplicateDetectionHistoryTimeWindow, forwardTo, forwardDeadLetteredMessagesTo, status, resourceName);

    /// <summary>Seeds a queue on a .NET tool broker. Existing stored queue settings take precedence on restart.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="name">The queue name.</param>
    /// <param name="maxDeliveryCount">Maximum delivery attempts before dead-lettering.</param>
    /// <param name="lockDuration">Message peek-lock duration.</param>
    /// <param name="defaultMessageTimeToLive">Default message time-to-live.</param>
    /// <param name="deadLetteringOnMessageExpiration">Whether expired messages move to the dead-letter subqueue.</param>
    /// <param name="requiresSession">Whether the queue requires sessions.</param>
    /// <param name="requiresDuplicateDetection">Whether duplicate detection is enabled.</param>
    /// <param name="duplicateDetectionHistoryTimeWindow">Duplicate detection history window.</param>
    /// <param name="forwardTo">Optional target entity name to forward messages to.</param>
    /// <param name="forwardDeadLetteredMessagesTo">Optional target entity name to forward dead-lettered messages to.</param>
    /// <param name="status">Initial entity status (<c>Active</c>, <c>Disabled</c>, <c>SendDisabled</c>, or <c>ReceiveDisabled</c>).</param>
    /// <param name="resourceName">Optional explicit Aspire resource name instead of the generated hash name.</param>
    /// <returns>The queue resource builder.</returns>
    [AspireExport("addToolQueue")]
    public static IResourceBuilder<ServiceBusLiteQueueResource> AddQueue(
        this IResourceBuilder<ServiceBusLiteToolResource> builder, string name,
        int? maxDeliveryCount = null, TimeSpan? lockDuration = null, TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null, bool? requiresSession = null,
        bool? requiresDuplicateDetection = null, TimeSpan? duplicateDetectionHistoryTimeWindow = null,
        string? forwardTo = null, string? forwardDeadLetteredMessagesTo = null,
        string? status = null, string? resourceName = null)
        => AddQueueCore(builder, name, maxDeliveryCount, lockDuration, defaultMessageTimeToLive,
            deadLetteringOnMessageExpiration, requiresSession, requiresDuplicateDetection,
            duplicateDetectionHistoryTimeWindow, forwardTo, forwardDeadLetteredMessagesTo, status, resourceName);

    /// <summary>Declares a configuration-owned topic on a container broker.</summary>
    /// <param name="builder">The container broker resource builder.</param>
    /// <param name="name">The topic name.</param>
    /// <param name="defaultMessageTimeToLive">Default message time-to-live.</param>
    /// <param name="requiresDuplicateDetection">Whether duplicate detection is enabled.</param>
    /// <param name="duplicateDetectionHistoryTimeWindow">Duplicate detection history window.</param>
    /// <param name="status">Initial entity status (<c>Active</c>, <c>Disabled</c>, or <c>SendDisabled</c>).</param>
    /// <param name="resourceName">Optional explicit Aspire resource name instead of the generated hash name.</param>
    /// <returns>The topic resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteTopicResource> AddTopic(
        this IResourceBuilder<ServiceBusLiteResource> builder, string name,
        TimeSpan? defaultMessageTimeToLive = null, bool? requiresDuplicateDetection = null,
        TimeSpan? duplicateDetectionHistoryTimeWindow = null, string? status = null, string? resourceName = null)
        => AddTopicCore(builder, name, defaultMessageTimeToLive, requiresDuplicateDetection,
            duplicateDetectionHistoryTimeWindow, status, resourceName);

    /// <summary>Declares a configuration-owned topic on a .NET tool broker.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="name">The topic name.</param>
    /// <param name="defaultMessageTimeToLive">Default message time-to-live.</param>
    /// <param name="requiresDuplicateDetection">Whether duplicate detection is enabled.</param>
    /// <param name="duplicateDetectionHistoryTimeWindow">Duplicate detection history window.</param>
    /// <param name="status">Initial entity status (<c>Active</c>, <c>Disabled</c>, or <c>SendDisabled</c>).</param>
    /// <param name="resourceName">Optional explicit Aspire resource name instead of the generated hash name.</param>
    /// <returns>The topic resource builder.</returns>
    [AspireExport("addToolTopic")]
    public static IResourceBuilder<ServiceBusLiteTopicResource> AddTopic(
        this IResourceBuilder<ServiceBusLiteToolResource> builder, string name,
        TimeSpan? defaultMessageTimeToLive = null, bool? requiresDuplicateDetection = null,
        TimeSpan? duplicateDetectionHistoryTimeWindow = null, string? status = null, string? resourceName = null)
        => AddTopicCore(builder, name, defaultMessageTimeToLive, requiresDuplicateDetection,
            duplicateDetectionHistoryTimeWindow, status, resourceName);

    /// <summary>Declares a subscription. Omitting rules gives the broker's default match-all rule.</summary>
    /// <param name="builder">The topic resource builder.</param>
    /// <param name="name">The subscription name.</param>
    /// <param name="maxDeliveryCount">Maximum delivery attempts before dead-lettering.</param>
    /// <param name="lockDuration">Message peek-lock duration.</param>
    /// <param name="defaultMessageTimeToLive">Default message time-to-live.</param>
    /// <param name="deadLetteringOnMessageExpiration">Whether expired messages move to the dead-letter subqueue.</param>
    /// <param name="requiresSession">Whether the subscription requires sessions.</param>
    /// <param name="forwardTo">Optional target entity name to forward messages to.</param>
    /// <param name="forwardDeadLetteredMessagesTo">Optional target entity name to forward dead-lettered messages to.</param>
    /// <param name="status">Initial entity status (<c>Active</c>, <c>Disabled</c>, or <c>ReceiveDisabled</c>).</param>
    /// <param name="resourceName">Optional explicit Aspire resource name instead of the generated hash name.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> AddSubscription(
        this IResourceBuilder<ServiceBusLiteTopicResource> builder, string name,
        int? maxDeliveryCount = null, TimeSpan? lockDuration = null, TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null, bool? requiresSession = null,
        string? forwardTo = null, string? forwardDeadLetteredMessagesTo = null,
        string? status = null, string? resourceName = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ValidateName(name);
        OptionalNonWhitespace(resourceName);
        var properties = new
        {
            MaxDeliveryCount = PositiveInt(maxDeliveryCount),
            LockDuration = Duration(lockDuration),
            DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive),
            DeadLetteringOnMessageExpiration = deadLetteringOnMessageExpiration,
            RequiresSession = requiresSession,
            ForwardTo = OptionalNonWhitespace(forwardTo),
            ForwardDeadLetteredMessagesTo = OptionalNonWhitespace(forwardDeadLetteredMessagesTo),
            Status = ValidateStatus(status, "Active", "Disabled", "ReceiveDisabled")
        };

        var sub = new ServiceBusLiteSubscriptionResource(builder.Resource, name, resourceName);
        builder.Resource.Subscriptions.Add(name, new { Name = name, Properties = properties, Rules = sub.Rules.Values });
        var subBuilder = builder.ApplicationBuilder.AddResource(sub)
            .WithParentRelationship(builder);
        CopyBrokerHealthChecks(builder.Resource.Broker, subBuilder);
        ServiceBusLiteEntityMonitor.TrackEntity(
            builder.ApplicationBuilder,
            builder.Resource.Broker,
            sub,
            ServiceBusLiteEntityMonitor.SubscriptionAtomPath(sub));
        subBuilder.WithDashboardCommands();
        return subBuilder;
    }

    /// <summary>Adds a SQL rule. The broker parses the predicate and optional action before readiness.</summary>
    /// <param name="builder">The subscription resource builder.</param>
    /// <param name="name">The rule name.</param>
    /// <param name="expression">The SQL filter predicate expression.</param>
    /// <param name="action">Optional SQL rule action expression.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithSqlRule(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder, string name, string expression, string? action = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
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
    /// <param name="builder">The subscription resource builder.</param>
    /// <param name="name">The rule name.</param>
    /// <param name="filter">The correlation filter criteria.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExportIgnore(Reason = "The typed filter carries heterogeneous .NET application properties.")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithCorrelationRule(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder, string name, ServiceBusLiteCorrelationFilter filter)
    {
        ArgumentNullException.ThrowIfNull(builder);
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

    /// <summary>Adds a correlation rule matching standard Service Bus message system properties.</summary>
    /// <param name="builder">The subscription resource builder.</param>
    /// <param name="name">The rule name.</param>
    /// <param name="correlationId">Optional correlation identifier to match.</param>
    /// <param name="contentType">Optional content type to match.</param>
    /// <param name="label">Optional subject/label to match.</param>
    /// <param name="messageId">Optional message identifier to match.</param>
    /// <param name="replyTo">Optional reply-to address to match.</param>
    /// <param name="replyToSessionId">Optional reply-to session identifier to match.</param>
    /// <param name="sessionId">Optional session identifier to match.</param>
    /// <param name="to">Optional destination address to match.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport("withSimpleCorrelationRule")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithCorrelationRule(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder, string name,
        string? correlationId = null, string? contentType = null, string? label = null,
        string? messageId = null, string? replyTo = null, string? replyToSessionId = null,
        string? sessionId = null, string? to = null)
        => builder.WithCorrelationRule(name, new ServiceBusLiteCorrelationFilter(
            correlationId, contentType, label, messageId, replyTo, replyToSessionId, sessionId, to));

    /// <summary>Mounts a single, read-only config file. Relative paths use the AppHost directory.</summary>
    /// <param name="builder">The container broker resource builder.</param>
    /// <param name="path">Configuration file path, relative to the AppHost directory or absolute.</param>
    /// <returns>The container broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithConfigFile(
        this IResourceBuilder<ServiceBusLiteResource> builder, string path)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var fullPath = ValidateConfigFile(builder.ApplicationBuilder, builder.Resource, path);
        return builder.WithAnnotation(new Configuration(usesFile: true))
            .WithBindMount(fullPath, ContainerConfigPath, isReadOnly: true)
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ContainerConfigPath);
    }

    internal static IResourceBuilder<ServiceBusLiteToolResource> ConfigureToolConfigFile(
        IResourceBuilder<ServiceBusLiteToolResource> builder, string path)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var fullPath = ValidateConfigFile(builder.ApplicationBuilder, builder.Resource, path);
        return builder.WithAnnotation(new Configuration(usesFile: true))
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", fullPath);
    }

    internal static bool TrySerializeConfiguration(IServiceBusLiteBrokerResource broker, out string json)
    {
        var config = broker.Annotations.OfType<Configuration>().SingleOrDefault();
        if (config is null || config.UsesFile)
        {
            json = string.Empty;
            return false;
        }

        json = config.Serialize(broker.Name);
        return true;
    }

    private static IResourceBuilder<ServiceBusLiteQueueResource> AddQueueCore<TBroker>(
        IResourceBuilder<TBroker> builder, string name,
        int? maxDeliveryCount, TimeSpan? lockDuration, TimeSpan? defaultMessageTimeToLive,
        bool? deadLetteringOnMessageExpiration, bool? requiresSession,
        bool? requiresDuplicateDetection, TimeSpan? duplicateDetectionHistoryTimeWindow,
        string? forwardTo, string? forwardDeadLetteredMessagesTo,
        string? status, string? resourceName)
        where TBroker : IServiceBusLiteBrokerResource
    {
        ArgumentNullException.ThrowIfNull(builder);
        OptionalNonWhitespace(resourceName);
        var properties = new
        {
            MaxDeliveryCount = PositiveInt(maxDeliveryCount),
            LockDuration = Duration(lockDuration),
            DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive),
            DeadLetteringOnMessageExpiration = deadLetteringOnMessageExpiration,
            RequiresSession = requiresSession,
            RequiresDuplicateDetection = requiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = Duration(duplicateDetectionHistoryTimeWindow),
            ForwardTo = OptionalNonWhitespace(forwardTo),
            ForwardDeadLetteredMessagesTo = OptionalNonWhitespace(forwardDeadLetteredMessagesTo),
            Status = ValidateStatus(status, "Active", "Disabled", "SendDisabled", "ReceiveDisabled")
        };

        var config = Declare(builder, name);
        var queue = new ServiceBusLiteQueueResource(builder.Resource, name, resourceName);
        var queueBuilder = builder.ApplicationBuilder.AddResource(queue)
            .WithParentRelationship(builder.Resource);
        CopyBrokerHealthChecks(builder.Resource, queueBuilder);
        config.Queues.Add(new { Name = name, Properties = properties });
        ServiceBusLiteEntityMonitor.TrackEntity(
            builder.ApplicationBuilder,
            builder.Resource,
            queue,
            ServiceBusLiteEntityMonitor.QueueAtomPath(queue));
        queueBuilder.WithDashboardCommands();
        return queueBuilder;
    }

    private static IResourceBuilder<ServiceBusLiteTopicResource> AddTopicCore<TBroker>(
        IResourceBuilder<TBroker> builder, string name,
        TimeSpan? defaultMessageTimeToLive, bool? requiresDuplicateDetection,
        TimeSpan? duplicateDetectionHistoryTimeWindow, string? status, string? resourceName)
        where TBroker : IServiceBusLiteBrokerResource
    {
        ArgumentNullException.ThrowIfNull(builder);
        OptionalNonWhitespace(resourceName);
        var properties = new
        {
            DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive),
            RequiresDuplicateDetection = requiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = Duration(duplicateDetectionHistoryTimeWindow),
            Status = ValidateStatus(status, "Active", "Disabled", "SendDisabled")
        };

        var config = Declare(builder, name);
        var topic = new ServiceBusLiteTopicResource(builder.Resource, name, resourceName);
        var topicBuilder = builder.ApplicationBuilder.AddResource(topic)
            .WithParentRelationship(builder.Resource);
        CopyBrokerHealthChecks(builder.Resource, topicBuilder);
        config.Topics.Add(new { Name = name, Properties = properties, Subscriptions = topic.Subscriptions.Values });
        ServiceBusLiteEntityMonitor.TrackEntity(
            builder.ApplicationBuilder,
            builder.Resource,
            topic,
            ServiceBusLiteEntityMonitor.TopicAtomPath(topic));
        return topicBuilder;
    }

    private static void CopyBrokerHealthChecks<TEntity>(
        IServiceBusLiteBrokerResource broker,
        IResourceBuilder<TEntity> entityBuilder)
        where TEntity : IResource
    {
        foreach (var healthCheck in broker.Annotations.OfType<HealthCheckAnnotation>())
        {
            entityBuilder.WithAnnotation(healthCheck);
        }
    }

    private static string ValidateConfigFile(IDistributedApplicationBuilder appBuilder, IResource broker, string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (broker.Annotations.OfType<Configuration>().Any())
        {
            throw ConflictingSources();
        }

        var fullPath = Path.GetFullPath(path, appBuilder.AppHostDirectory);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException("ServiceBus Lite configuration file not found.", fullPath);
        }

        return fullPath;
    }

    private static Configuration Declare<TBroker>(IResourceBuilder<TBroker> builder, string name)
        where TBroker : IServiceBusLiteBrokerResource
    {
        ValidateName(name);
        var config = builder.Resource.Annotations.OfType<Configuration>().SingleOrDefault();
        if (config is null)
        {
            config = new Configuration(usesFile: false);
            builder.WithAnnotation(config);
            if (builder is IResourceBuilder<ServiceBusLiteResource> containerBuilder)
            {
                containerBuilder
                    .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ContainerConfigPath)
                    .WithContainerFiles("/app", (_, _) => Task.FromResult<IEnumerable<ContainerFileSystemItem>>(
                        [new ContainerFile { Name = "Config.json", Contents = config.Serialize(builder.Resource.Name) }]));
            }
            else
            {
                builder.WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ToolConfigFileName);
            }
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

    private static int? PositiveInt(int? value)
    {
        if (value <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(value), "Value must be positive.");
        }

        return value;
    }

    private static string? Duration(TimeSpan? value)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(value), "Duration must be positive.");
        }

        return value is null ? null : XmlConvert.ToString(value.Value);
    }

    private static string? OptionalNonWhitespace(string? value)
    {
        if (value is null)
        {
            return null;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        return value;
    }

    private static string? ValidateStatus(string? status, params ReadOnlySpan<string> allowed)
    {
        if (status is null)
        {
            return null;
        }

        var trimmed = status.Trim();
        foreach (var candidate in allowed)
        {
            if (string.Equals(trimmed, candidate, StringComparison.OrdinalIgnoreCase))
            {
                return candidate;
            }
        }

        throw new ArgumentException($"Unsupported status '{status}'.", nameof(status));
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
