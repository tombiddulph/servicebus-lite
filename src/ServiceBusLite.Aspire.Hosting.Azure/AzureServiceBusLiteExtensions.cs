using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;

namespace Aspire.Hosting;

/// <summary>
/// Configures <see cref="AzureServiceBusResource"/> resources to run locally against a ServiceBus Lite container
/// in Aspire run mode without changing publish-mode Bicep or manifest output.
/// </summary>
public static class AzureServiceBusLiteExtensions
{
    private const string DefaultRegistry = "ghcr.io";
    private const string DefaultImage = "tombiddulph/servicebus-lite";
    private const string DefaultTag = "0.2.0-preview.1";
    private const string ConfigPath = "/app/Config.json";
    private const string EmulatorEndpointName = "emulator";
    private const string AdminEndpointName = "admin";
    private const string SharedAccessCredentials = "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    /// <summary>
    /// Configures an <see cref="AzureServiceBusResource"/> to run locally using ServiceBus Lite in Aspire run mode.
    /// In publish mode this is a no-op so Azure provisioning output stays unchanged.
    /// </summary>
    /// <param name="builder">The Azure Service Bus resource builder.</param>
    /// <param name="configureContainer">Optional callback to customize the emulator container resource.</param>
    /// <returns>The original <see cref="AzureServiceBusResource"/> builder.</returns>
    /// <exception cref="InvalidOperationException">The resource is already configured as an emulator.</exception>
    [AspireExport(RunSyncOnBackgroundThread = true)]
    public static IResourceBuilder<AzureServiceBusResource> RunAsServiceBusLite(
        this IResourceBuilder<AzureServiceBusResource> builder,
        Action<IResourceBuilder<AzureServiceBusEmulatorResource>>? configureContainer = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        if (!builder.ApplicationBuilder.ExecutionContext.IsRunMode)
        {
            return builder;
        }

        if (builder.Resource.Annotations.OfType<EmulatorResourceAnnotation>().Any())
        {
            throw new InvalidOperationException(
                $"Resource '{builder.Resource.Name}' is already configured to run as an emulator.");
        }

        builder.WithAnnotation(new EmulatorResourceAnnotation());

        var emulatorBuilder = builder.ApplicationBuilder.CreateResourceBuilder(
            new AzureServiceBusEmulatorResource(builder.Resource));

        var adminEndpoint = builder.Resource.GetEndpoint(AdminEndpointName);
        var adminHttp = builder.Resource.GetEndpoint(AdminEndpointName, KnownNetworkIdentifiers.LocalhostNetwork);

        var state = GetOrCreateConfigState(builder.Resource);

        emulatorBuilder
            .WithImage(DefaultImage, DefaultTag)
            .WithImageRegistry(DefaultRegistry)
            .WithImagePullPolicy(ImagePullPolicy.Missing)
            .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
            .WithEndpoint(name: EmulatorEndpointName, targetPort: 5672)
            .WithHttpEndpoint(name: AdminEndpointName, targetPort: 5300)
            .WithEndpoint(AdminEndpointName, e => e.ExcludeReferenceEndpoint = true)
            .WithEnvironment("SERVICEBUSLITE_ADMIN_ALIAS", $"{adminEndpoint.Property(EndpointProperty.Host)}")
            .WithHttpHealthCheck(path: "/health", endpointName: AdminEndpointName)
            .WithResourceTypeDisplayName("ServiceBus Lite")
            .WithIconName("MailMultiple")
            .WithUrlForEndpoint(adminHttp, url =>
            {
                url.Url = $"http://localhost:{adminHttp.Port}/health";
                url.DisplayText = "Health";
            })
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ConfigPath)
            .WithContainerFiles("/app", (_, _) => Task.FromResult<IEnumerable<ContainerFileSystemItem>>(
                [
                    new ContainerFile
                    {
                        Name = "Config.json",
                        Contents = SerializeTopology(builder.ApplicationBuilder.Resources, builder.Resource)
                    }
                ]));

        state.GeneratedFilesAnnotation = builder.Resource.Annotations
            .OfType<ContainerFileSystemCallbackAnnotation>()
            .Last();

        configureContainer?.Invoke(emulatorBuilder);
        return builder;
    }

    /// <summary>
    /// Configures the emulator container to use a locally built ServiceBus Lite image with <see cref="ImagePullPolicy.Never"/>.
    /// </summary>
    /// <param name="builder">The ServiceBus emulator container builder.</param>
    /// <param name="tag">The local image tag. Defaults to <c>local</c>.</param>
    /// <returns>The emulator container builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusEmulatorResource> WithLocalImage(
        this IResourceBuilder<AzureServiceBusEmulatorResource> builder,
        string tag = "local")
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(tag);

        return builder
            .WithImage("servicebus-lite", tag)
            .WithImageRegistry(null!)
            .WithImagePullPolicy(ImagePullPolicy.Never);
    }

    /// <summary>
    /// Mounts a named SQLite data volume at <c>/data</c>, exclusive to one running broker,
    /// and sets <c>SERVICEBUSLITE_METADATA_PATH=/data/broker.db</c>.
    /// </summary>
    /// <param name="builder">The ServiceBus emulator container builder.</param>
    /// <param name="name">Optional Docker volume name. Defaults to an AppHost-scoped name.</param>
    /// <returns>The emulator container builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusEmulatorResource> WithServiceBusLiteDataVolume(
        this IResourceBuilder<AzureServiceBusEmulatorResource> builder,
        string? name = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        name ??= VolumeNameGenerator.Generate(builder, "data");
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        if (!char.IsAsciiLetterOrDigit(name[0]) ||
            name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('_' or '.' or '-')))
        {
            throw new ArgumentException("Expected a Docker volume name.", nameof(name));
        }

        foreach (var resource in builder.ApplicationBuilder.Resources)
        {
            if (resource is not (AzureServiceBusResource or ServiceBusLiteResource))
            {
                continue;
            }

            foreach (var mount in resource.Annotations.OfType<ContainerMountAnnotation>())
            {
                if (ReferenceEquals(resource.Annotations, builder.Resource.Annotations) && mount.Target == "/data")
                {
                    throw new InvalidOperationException($"Broker '{resource.Name}' already has a data mount.");
                }

                if (mount.Type == ContainerMountType.Volume && mount.Source == name)
                {
                    throw new InvalidOperationException($"Volume '{name}' is already mounted by broker '{resource.Name}'.");
                }
            }
        }

        return builder
            .WithVolume(name, "/data")
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "/data/broker.db");
    }

    /// <summary>
    /// Exports ServiceBus Lite traces and metrics to Aspire's OTLP collector.
    /// </summary>
    /// <param name="builder">The ServiceBus emulator container builder.</param>
    /// <returns>The emulator container builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusEmulatorResource> WithServiceBusLiteDiagnostics(
        this IResourceBuilder<AzureServiceBusEmulatorResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder
            .WithOtlpExporter()
            .WithEnvironment("SERVICEBUSLITE_OTEL_ENABLED", "true");
    }

    /// <summary>
    /// Enables or disables structured JSON operation logs on container stdout.
    /// </summary>
    /// <param name="builder">The ServiceBus emulator container builder.</param>
    /// <param name="enabled">Whether operation logs are enabled.</param>
    /// <returns>The emulator container builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusEmulatorResource> WithServiceBusLiteOperationLogs(
        this IResourceBuilder<AzureServiceBusEmulatorResource> builder,
        bool enabled = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", enabled ? "true" : "false");
    }

    /// <summary>
    /// Mounts a read-only <c>Config.json</c> file at <c>/app/Config.json</c> instead of generating one from Aspire entity declarations.
    /// Relative paths resolve from the AppHost directory.
    /// </summary>
    /// <param name="builder">The ServiceBus emulator container builder.</param>
    /// <param name="path">Path to the ServiceBus Lite configuration file.</param>
    /// <returns>The emulator container builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusEmulatorResource> WithServiceBusLiteConfigFile(
        this IResourceBuilder<AzureServiceBusEmulatorResource> builder,
        string path)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        var state = GetOrCreateConfigState(builder.Resource);
        if (state.UsesFile)
        {
            throw new InvalidOperationException(
                $"Resource '{builder.Resource.Name}' already has a ServiceBus Lite configuration file.");
        }

        var fullPath = Path.GetFullPath(path, builder.ApplicationBuilder.AppHostDirectory);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException("ServiceBus Lite configuration file not found.", fullPath);
        }

        state.UsesFile = true;
        if (state.GeneratedFilesAnnotation is not null)
        {
            builder.Resource.Annotations.Remove(state.GeneratedFilesAnnotation);
            state.GeneratedFilesAnnotation = null;
        }

        return builder
            .WithBindMount(fullPath, ConfigPath, isReadOnly: true)
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ConfigPath);
    }

    /// <summary>
    /// Attaches a SQL filter rule (and optional SQL action) to an <see cref="AzureServiceBusSubscriptionResource"/>
    /// for ServiceBus Lite run-mode topology export. Ignored in publish mode.
    /// </summary>
    /// <param name="builder">The subscription resource builder.</param>
    /// <param name="name">The rule name.</param>
    /// <param name="sqlExpression">The SQL filter expression.</param>
    /// <param name="sqlAction">Optional SQL action expression.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<AzureServiceBusSubscriptionResource> WithServiceBusLiteSqlRule(
        this IResourceBuilder<AzureServiceBusSubscriptionResource> builder,
        string name,
        string sqlExpression,
        string? sqlAction = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(sqlExpression);
        if (sqlAction is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(sqlAction);
        }

        if (builder.Resource.Annotations.OfType<SqlRuleAnnotation>()
                .Any(r => string.Equals(r.Name, name, StringComparison.OrdinalIgnoreCase)) ||
            builder.Resource.Rules
                .Any(r => string.Equals(r.Name, name, StringComparison.OrdinalIgnoreCase)))
        {
            throw new ArgumentException($"A rule named '{name}' already exists on subscription '{builder.Resource.SubscriptionName}'.", nameof(name));
        }

        return builder.WithAnnotation(new SqlRuleAnnotation(name, sqlExpression, sqlAction));
    }

    /// <summary>
    /// Returns the HTTP Atom administration connection string expression for <c>ServiceBusAdministrationClient</c>
    /// when running against ServiceBus Lite in run mode.
    /// </summary>
    /// <param name="builder">The Azure Service Bus resource builder.</param>
    /// <returns>A <see cref="ReferenceExpression"/> targeting the <c>admin</c> endpoint in run mode, or the namespace connection string in publish mode.</returns>
    /// <exception cref="InvalidOperationException">Thrown in run mode when <see cref="RunAsServiceBusLite"/> has not been configured.</exception>
    [AspireExport]
    public static ReferenceExpression GetAdministrationConnectionString(
        this IResourceBuilder<AzureServiceBusResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        if (!builder.ApplicationBuilder.ExecutionContext.IsRunMode)
        {
            return builder.Resource.ConnectionStringExpression;
        }

        if (!builder.Resource.IsEmulator ||
            !builder.Resource.Annotations.OfType<EndpointAnnotation>()
                .Any(e => string.Equals(e.Name, AdminEndpointName, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException(
                $"Resource '{builder.Resource.Name}' is not configured with RunAsServiceBusLite().");
        }

        var adminEndpoint = builder.Resource.GetEndpoint(AdminEndpointName);
        return ReferenceExpression.Create(
            $"Endpoint=sb://{adminEndpoint.Property(EndpointProperty.HostAndPort)};{SharedAccessCredentials}");
    }

    private static ConfigStateAnnotation GetOrCreateConfigState(IResource resource)
    {
        var state = resource.Annotations.OfType<ConfigStateAnnotation>().SingleOrDefault();
        if (state is null)
        {
            state = new ConfigStateAnnotation();
            resource.Annotations.Add(state);
        }

        return state;
    }

    private static string SerializeTopology(IResourceCollection resources, AzureServiceBusResource bus)
    {
        var queues = resources
            .OfType<AzureServiceBusQueueResource>()
            .Where(q => ReferenceEquals(q.Parent, bus))
            .Select(SerializeQueue)
            .ToList();

        var topics = resources
            .OfType<AzureServiceBusTopicResource>()
            .Where(t => ReferenceEquals(t.Parent, bus))
            .Select(t => SerializeTopic(t, resources))
            .ToList();

        return JsonSerializer.Serialize(new
        {
            UserConfig = new
            {
                Namespaces = new[]
                {
                    new
                    {
                        bus.Name,
                        Queues = queues,
                        Topics = topics
                    }
                }
            }
        }, JsonOptions);
    }

    private static object SerializeQueue(AzureServiceBusQueueResource queue) =>
        new
        {
            Name = queue.QueueName,
            Properties = new
            {
                queue.DeadLetteringOnMessageExpiration,
                DefaultMessageTimeToLive = FormatDuration(queue.DefaultMessageTimeToLive),
                DuplicateDetectionHistoryTimeWindow = FormatDuration(queue.DuplicateDetectionHistoryTimeWindow),
                queue.ForwardDeadLetteredMessagesTo,
                queue.ForwardTo,
                LockDuration = FormatDuration(queue.LockDuration),
                queue.MaxDeliveryCount,
                queue.RequiresDuplicateDetection,
                queue.RequiresSession
            }
        };

    private static object SerializeTopic(AzureServiceBusTopicResource topic, IResourceCollection resources)
    {
        var subscriptions = resources
            .OfType<AzureServiceBusSubscriptionResource>()
            .Where(s => ReferenceEquals(s.Parent, topic))
            .Select(SerializeSubscription)
            .ToList();

        return new
        {
            Name = topic.TopicName,
            Properties = new
            {
                DefaultMessageTimeToLive = FormatDuration(topic.DefaultMessageTimeToLive),
                DuplicateDetectionHistoryTimeWindow = FormatDuration(topic.DuplicateDetectionHistoryTimeWindow),
                topic.RequiresDuplicateDetection
            },
            Subscriptions = subscriptions
        };
    }

    private static object SerializeSubscription(AzureServiceBusSubscriptionResource subscription)
    {
        var rules = new List<object>();
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var rule in subscription.Rules)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(rule.Name);
            if (!names.Add(rule.Name))
            {
                throw new ArgumentException(
                    $"A rule named '{rule.Name}' already exists on subscription '{subscription.SubscriptionName}'.");
            }

            if (rule.FilterType != AzureServiceBusFilterType.CorrelationFilter)
            {
                throw new NotSupportedException(
                    $"Rule '{rule.Name}' on subscription '{subscription.SubscriptionName}' uses FilterType '{rule.FilterType}', which does not expose a SQL expression in Aspire. Use WithServiceBusLiteSqlRule(...) instead.");
            }

            rules.Add(SerializeCorrelationRule(rule));
        }

        foreach (var sqlRule in subscription.Annotations.OfType<SqlRuleAnnotation>())
        {
            if (!names.Add(sqlRule.Name))
            {
                throw new ArgumentException(
                    $"A rule named '{sqlRule.Name}' already exists on subscription '{subscription.SubscriptionName}'.");
            }

            rules.Add(new
            {
                sqlRule.Name,
                Properties = new
                {
                    FilterType = "Sql",
                    SqlFilter = new { sqlRule.SqlExpression },
                    Action = sqlRule.SqlAction is null ? null : new { SqlExpression = sqlRule.SqlAction }
                }
            });
        }

        return new
        {
            Name = subscription.SubscriptionName,
            Properties = new
            {
                subscription.DeadLetteringOnMessageExpiration,
                DefaultMessageTimeToLive = FormatDuration(subscription.DefaultMessageTimeToLive),
                subscription.ForwardDeadLetteredMessagesTo,
                subscription.ForwardTo,
                LockDuration = FormatDuration(subscription.LockDuration),
                subscription.MaxDeliveryCount,
                subscription.RequiresSession
            },
            Rules = rules
        };
    }

    private static object SerializeCorrelationRule(AzureServiceBusRule rule)
    {
        var filter = rule.CorrelationFilter;
        Dictionary<string, object>? appProperties = null;

        if (filter?.Properties is { Count: > 0 } properties)
        {
            appProperties = new Dictionary<string, object>(properties.Count, StringComparer.Ordinal);
            foreach (var (key, value) in properties)
            {
                if (value is null)
                {
                    throw new ArgumentException(
                        $"Correlation property '{key}' on rule '{rule.Name}' must not be null.");
                }

                appProperties[key] = value;
            }

            var element = JsonSerializer.SerializeToElement(appProperties, JsonOptions);
            foreach (var prop in element.EnumerateObject())
            {
                if (prop.Value.ValueKind is JsonValueKind.Null or JsonValueKind.Object or JsonValueKind.Array)
                {
                    throw new ArgumentException(
                        $"Correlation property '{prop.Name}' on rule '{rule.Name}' must be a non-null JSON scalar.");
                }
            }
        }

        return new
        {
            rule.Name,
            Properties = new
            {
                FilterType = "Correlation",
                CorrelationFilter = new
                {
                    filter?.CorrelationId,
                    filter?.ContentType,
                    Label = filter?.Subject,
                    filter?.MessageId,
                    filter?.ReplyTo,
                    filter?.ReplyToSessionId,
                    filter?.SessionId,
                    To = filter?.SendTo,
                    Properties = appProperties
                }
            }
        };
    }

    private static string? FormatDuration(TimeSpan? value)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(value), "Duration must be positive.");
        }

        return value is null ? null : XmlConvert.ToString(value.Value);
    }

    private sealed class ConfigStateAnnotation : IResourceAnnotation
    {
        public bool UsesFile { get; set; }
        public ContainerFileSystemCallbackAnnotation? GeneratedFilesAnnotation { get; set; }
    }

    private sealed class SqlRuleAnnotation(string name, string sqlExpression, string? sqlAction) : IResourceAnnotation
    {
        public string Name { get; } = name;
        public string SqlExpression { get; } = sqlExpression;
        public string? SqlAction { get; } = sqlAction;
    }
}
