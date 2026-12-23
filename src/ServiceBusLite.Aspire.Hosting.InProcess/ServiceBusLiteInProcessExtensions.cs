using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Aspire.Hosting.InProcess;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace Aspire.Hosting;

/// <summary>
/// Registers and configures an in-process ServiceBus Lite broker in an Aspire AppHost
/// with live dashboard telemetry, interactive commands, companion Explorer UI, virtual clock, and fast resets.
/// </summary>
public static partial class ServiceBusLiteInProcessExtensions
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    /// <summary>
    /// Adds an in-process native ServiceBus Lite broker running directly inside the AppHost on dynamic loopback ports.
    /// </summary>
    /// <param name="builder">The AppHost builder.</param>
    /// <param name="name">Unique resource name and default messaging connection string name.</param>
    /// <param name="initialTime">Optional initial UTC time to enable manual virtual clock advancement.</param>
    /// <param name="databasePath">Optional SQLite file path; defaults to pure in-memory storage.</param>
    /// <returns>The in-process broker resource builder.</returns>
    /// <exception cref="InvalidOperationException">Thrown when called outside Aspire run mode.</exception>
    public static IResourceBuilder<ServiceBusLiteInProcessResource> AddInProcessServiceBusLite(
        this IDistributedApplicationBuilder builder,
        [ResourceName] string name,
        DateTimeOffset? initialTime = null,
        string? databasePath = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!builder.ExecutionContext.IsRunMode)
        {
            throw new InvalidOperationException("ServiceBus Lite in-process broker is for local development and testing only. Register it only in Aspire run mode.");
        }

        var resource = new ServiceBusLiteInProcessResource(name, initialTime, databasePath);
        var healthCheckKey = $"sbl_inproc_{name}_{Guid.NewGuid():N}";

        builder.Services.AddHealthChecks().AddCheck(healthCheckKey, () =>
            resource.IsReady
                ? HealthCheckResult.Healthy()
                : HealthCheckResult.Unhealthy("ServiceBus Lite in-process broker is not ready."));

        var brokerBuilder = builder.AddResource(resource)
            .WithEndpoint(name: resource.AmqpEndpoint.EndpointName, scheme: "tcp", isProxied: false)
            .WithHttpEndpoint(name: resource.HttpEndpoint.EndpointName, isProxied: false)
            .WithHealthCheck(healthCheckKey)
            .WithResourceTypeDisplayName("ServiceBus Lite")
            .WithIconName("MailMultiple")
            .WithUrls(ctx =>
            {
                if (resource.Runtime is { } runtime)
                {
                    AddOrUpdateUrl(ctx.Urls, "Health", $"http://127.0.0.1:{runtime.HttpPort}/health", sortOrder: 10);
                    if (runtime.ExplorerEndpoint is { } explorer)
                    {
                        AddOrUpdateUrl(ctx.Urls, "Explorer", $"{explorer.GetLeftPart(UriPartial.Authority)}/$explorer/", sortOrder: 20);
                    }
                }
            })
            .WithCommand(
                "sbl-reset",
                "Reset Broker State",
                async ctx =>
                {
                    if (!resource.IsReady)
                    {
                        return CommandResults.Failure("Broker is not ready.");
                    }

                    await resource.ResetStateAsync(ctx.CancellationToken).ConfigureAwait(false);
                    return CommandResults.Success("Broker state reset.");
                },
                new CommandOptions
                {
                    Description = "Clears all messages, locks, schedules, dead-letters, and duplicate history while preserving configured topology.",
                    IconName = "ArrowReset"
                });

        if (initialTime.HasValue)
        {
            brokerBuilder
                .WithCommand(
                    "sbl-advance-1m",
                    "Advance Clock +1m",
                    ctx =>
                    {
                        if (!resource.IsReady)
                        {
                            return Task.FromResult(CommandResults.Failure("Broker is not ready."));
                        }

                        resource.AdvanceTime(TimeSpan.FromMinutes(1));
                        return Task.FromResult(CommandResults.Success($"Virtual time advanced to {resource.UtcNow:O}."));
                    },
                    new CommandOptions
                    {
                        Description = "Advances the broker's virtual UTC clock by 1 minute.",
                        IconName = "Clock"
                    })
                .WithCommand(
                    "sbl-advance-1h",
                    "Advance Clock +1h",
                    ctx =>
                    {
                        if (!resource.IsReady)
                        {
                            return Task.FromResult(CommandResults.Failure("Broker is not ready."));
                        }

                        resource.AdvanceTime(TimeSpan.FromHours(1));
                        return Task.FromResult(CommandResults.Success($"Virtual time advanced to {resource.UtcNow:O}."));
                    },
                    new CommandOptions
                    {
                        Description = "Advances the broker's virtual UTC clock by 1 hour.",
                        IconName = "ClockAlarm"
                    });
        }

        var lifetimeHandle = new InProcessLifecycleHandle(resource);
        brokerBuilder.WithAnnotation(new InProcessLifecycleAnnotation(lifetimeHandle));
        builder.Services.AddSingleton<IAsyncDisposable>(sp =>
        {
            var lifetime = sp.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStopping.Register(() => _ = lifetimeHandle.DisposeAsync().AsTask());
            return lifetimeHandle;
        });

        builder.OnBeforeStart(async (e, ct) =>
        {
            ct.ThrowIfCancellationRequested();
            RejectContainerConsumers(e.Model, resource);

            // Ensure the DI singleton is resolved so disposal runs when the DistributedApplication disposes.
            _ = e.Services.GetServices<IAsyncDisposable>();

            if (!resource.Annotations.OfType<ExplicitStartupAnnotation>().Any())
            {
                await lifetimeHandle.EnsureStartedAsync(e.Services, ct).ConfigureAwait(false);
            }
        });

        brokerBuilder.OnInitializeResource(async (res, e, ct) =>
        {
            await lifetimeHandle.EnsureStartedAsync(e.Services, ct).ConfigureAwait(false);
            await e.Eventing.PublishResourceEndpointsAllocatedAsync(
                new ResourceEndpointsAllocatedEvent(res, e.Services), ct).ConfigureAwait(false);
            await lifetimeHandle.EnsureDashboardCoordinatorStartedAsync(
                e.Services.GetRequiredService<DistributedApplicationModel>(),
                e.Notifications,
                e.Services.GetRequiredService<ResourceLoggerService>(),
                ct).ConfigureAwait(false);
        });

        return brokerBuilder;
    }

    /// <summary>Seeds a queue at broker startup and registers a child queue resource for WaitFor and dashboard observability.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessQueueResource> AddQueue(
        this IResourceBuilder<ServiceBusLiteInProcessResource> builder,
        string name,
        int? maxDeliveryCount = null,
        TimeSpan? lockDuration = null,
        TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var properties = DeliveryProperties(maxDeliveryCount, lockDuration, defaultMessageTimeToLive, deadLetteringOnMessageExpiration);
        var config = Declare(builder, name);
        var queue = new ServiceBusLiteInProcessQueueResource(builder.Resource, name);
        config.Queues.Add(new { Name = name, Properties = properties });

        var queueBuilder = builder.ApplicationBuilder.AddResource(queue)
            .WithParentRelationship(builder)
            .WithResourceTypeDisplayName("ServiceBus Queue")
            .WithIconName("MailInbox");

        AddEntityCommands(queueBuilder, builder.Resource, EntityKind.Queue, name, topicName: null);
        var lifetimeHandle = builder.Resource.Annotations.OfType<InProcessLifecycleAnnotation>().Single().Handle;
        WireChildLifecycle(queueBuilder, builder.Resource, lifetimeHandle, () => $"queue={Uri.EscapeDataString(name)}");
        return queueBuilder;
    }

    /// <summary>Declares a configuration-owned topic and registers a child topic resource.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessTopicResource> AddTopic(
        this IResourceBuilder<ServiceBusLiteInProcessResource> builder,
        string name,
        TimeSpan? defaultMessageTimeToLive = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var properties = new { DefaultMessageTimeToLive = Duration(defaultMessageTimeToLive) };
        var config = Declare(builder, name);
        var topic = new ServiceBusLiteInProcessTopicResource(builder.Resource, name);
        config.Topics.Add(new { Name = name, Properties = properties, Subscriptions = topic.Subscriptions.Values });

        var topicBuilder = builder.ApplicationBuilder.AddResource(topic)
            .WithParentRelationship(builder)
            .WithResourceTypeDisplayName("ServiceBus Topic")
            .WithIconName("MailMultiple");

        var lifetimeHandle = builder.Resource.Annotations.OfType<InProcessLifecycleAnnotation>().Single().Handle;
        WireChildLifecycle(topicBuilder, builder.Resource, lifetimeHandle, () => $"topic={Uri.EscapeDataString(name)}");
        return topicBuilder;
    }

    /// <summary>Declares a subscription on a topic and registers a child subscription resource.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> AddSubscription(
        this IResourceBuilder<ServiceBusLiteInProcessTopicResource> builder,
        string name,
        int? maxDeliveryCount = null,
        TimeSpan? lockDuration = null,
        TimeSpan? defaultMessageTimeToLive = null,
        bool? deadLetteringOnMessageExpiration = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ValidateName(name);
        var properties = DeliveryProperties(maxDeliveryCount, lockDuration, defaultMessageTimeToLive, deadLetteringOnMessageExpiration);
        var sub = new ServiceBusLiteInProcessSubscriptionResource(builder.Resource, name);
        builder.Resource.Subscriptions.Add(name, new { Name = name, Properties = properties, Rules = sub.Rules.Values });

        var subBuilder = builder.ApplicationBuilder.AddResource(sub)
            .WithParentRelationship(builder)
            .WithResourceTypeDisplayName("ServiceBus Subscription")
            .WithIconName("MailTemplate");

        AddEntityCommands(subBuilder, builder.Resource.Broker, EntityKind.Subscription, name, builder.Resource.EntityName);
        var lifetimeHandle = builder.Resource.Broker.Annotations.OfType<InProcessLifecycleAnnotation>().Single().Handle;
        WireChildLifecycle(subBuilder, builder.Resource.Broker, lifetimeHandle,
            () => $"topic={Uri.EscapeDataString(builder.Resource.EntityName)}&subscription={Uri.EscapeDataString(name)}");
        return subBuilder;
    }

    /// <summary>Adds a SQL filter rule (and optional SQL action) to a subscription.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> WithSqlRule(
        this IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> builder,
        string name,
        string expression,
        string? action = null)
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

    /// <summary>Adds a correlation filter rule to a subscription.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> WithCorrelationRule(
        this IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> builder,
        string name,
        ServiceBusLiteCorrelationFilter filter)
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

    /// <summary>Seeds broker topology from an existing Config.json file. Relative paths use the AppHost directory.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessResource> WithConfigFile(
        this IResourceBuilder<ServiceBusLiteInProcessResource> builder,
        string path)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (builder.Resource.Annotations.OfType<ConfigurationAnnotation>().Any())
        {
            throw ConflictingSources();
        }

        var fullPath = Path.GetFullPath(path, builder.ApplicationBuilder.AppHostDirectory);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException("ServiceBus Lite configuration file not found.", fullPath);
        }

        return builder.WithAnnotation(new ConfigurationAnnotation(usesFile: true, filePath: fullPath));
    }

    /// <summary>Enables or disables the companion in-process Blazor Explorer UI (<c>ExplorerHostServer</c>).</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessResource> WithManagementUi(
        this IResourceBuilder<ServiceBusLiteInProcessResource> builder,
        bool enabled = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var annotation = builder.Resource.Annotations.OfType<ManagementUiAnnotation>().SingleOrDefault();
        if (annotation is null)
        {
            annotation = new ManagementUiAnnotation();
            builder.WithAnnotation(annotation);
        }

        annotation.Enabled = enabled;
        return builder;
    }

    /// <summary>Adds a clickable Explorer deep link to this queue when <c>WithManagementUi()</c> is enabled on the broker.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessQueueResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteInProcessQueueResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithAnnotation(new ExplorerLinkRequestedAnnotation());
    }

    /// <summary>Adds a clickable Explorer deep link to this topic when <c>WithManagementUi()</c> is enabled on the broker.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessTopicResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteInProcessTopicResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithAnnotation(new ExplorerLinkRequestedAnnotation());
    }

    /// <summary>Adds a clickable Explorer deep link to this subscription when <c>WithManagementUi()</c> is enabled on the broker.</summary>
    public static IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteInProcessSubscriptionResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithAnnotation(new ExplorerLinkRequestedAnnotation());
    }

    /// <summary>Advances the virtual UTC clock of an in-process ServiceBus Lite broker resource.</summary>
    public static void AdvanceServiceBusTime(this DistributedApplication app, string resourceName, TimeSpan elapsed)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        GetInProcessResource(app, resourceName).AdvanceTime(elapsed);
    }

    /// <summary>Resets all message, lock, schedule, dead-letter, and duplicate history state on an in-process broker.</summary>
    public static Task ResetServiceBusAsync(
        this DistributedApplication app,
        string resourceName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        return GetInProcessResource(app, resourceName).ResetStateAsync(cancellationToken);
    }

    /// <summary>Resolves the HTTP administration connection string for the named ServiceBus Lite resource.</summary>
    public static async Task<string> GetServiceBusAdministrationConnectionStringAsync(
        this DistributedApplication app,
        string resourceName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();
        var resource = model.Resources.FirstOrDefault(r => string.Equals(r.Name, resourceName, StringComparison.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException($"Resource '{resourceName}' was not found.");

        ReferenceExpression expression = resource switch
        {
            ServiceBusLiteInProcessResource inProcess => inProcess.AdministrationConnectionStringExpression,
            ServiceBusLiteResource container => container.AdministrationConnectionStringExpression,
            ServiceBusLiteToolResource tool => tool.AdministrationConnectionStringExpression,
            _ => throw new InvalidOperationException($"Resource '{resourceName}' is not a ServiceBus Lite broker resource.")
        };

        return await expression.GetValueAsync(cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Administration connection string for '{resourceName}' resolved to null.");
    }

    private static ServiceBusLiteInProcessResource GetInProcessResource(DistributedApplication app, string resourceName)
    {
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();
        return model.Resources.OfType<ServiceBusLiteInProcessResource>()
                   .FirstOrDefault(r => string.Equals(r.Name, resourceName, StringComparison.OrdinalIgnoreCase))
               ?? throw new InvalidOperationException($"In-process ServiceBus Lite resource '{resourceName}' was not found.");
    }

    private static void AddEntityCommands<TResource>(
        IResourceBuilder<TResource> builder,
        ServiceBusLiteInProcessResource broker,
        EntityKind kind,
        string entityName,
        string? topicName)
        where TResource : IResource
    {
        builder
            .WithCommand(
                "sbl-purge-active",
                "Purge Active Messages",
                ctx => ServiceBusLiteInProcessDashboardCoordinator.ExecutePurgeAsync(
                    broker, kind, entityName, topicName, Subqueue.Main, ctx.CancellationToken),
                new CommandOptions { IconName = "Delete" })
            .WithCommand(
                "sbl-purge-dlq",
                "Purge Dead Letters",
                ctx => ServiceBusLiteInProcessDashboardCoordinator.ExecutePurgeAsync(
                    broker, kind, entityName, topicName, Subqueue.DeadLetter, ctx.CancellationToken),
                new CommandOptions { IconName = "DeleteDismiss" })
            .WithCommand(
                "sbl-redrive-dlq",
                "Redrive Dead Letters",
                ctx => ServiceBusLiteInProcessDashboardCoordinator.ExecuteRedriveDeadLettersAsync(
                    broker, kind, entityName, topicName, ctx.CancellationToken),
                new CommandOptions { IconName = "ArrowReplyAll" })
            .WithCommand(
                "sbl-pause-receives",
                "Pause Receives",
                ctx => ServiceBusLiteInProcessDashboardCoordinator.ExecuteSetReceiveStatusAsync(
                    broker, kind, entityName, topicName, MessagingStatus.ReceiveDisabled, ctx.CancellationToken),
                new CommandOptions { IconName = "Pause" })
            .WithCommand(
                "sbl-resume",
                "Resume",
                ctx => ServiceBusLiteInProcessDashboardCoordinator.ExecuteSetReceiveStatusAsync(
                    broker, kind, entityName, topicName, MessagingStatus.Active, ctx.CancellationToken),
                new CommandOptions { IconName = "Play" });
    }

    internal static void RejectContainerConsumers(DistributedApplicationModel model, ServiceBusLiteInProcessResource resource)
    {
        foreach (var consumer in model.Resources.Where(r => r.IsContainer()))
        {
            if (consumer.Annotations.OfType<ResourceRelationshipAnnotation>()
                .Any(a => (a.Resource == resource || (a.Resource is IServiceBusLiteInProcessChild child && child.Broker == resource))
                          && a.Type == "Reference"))
            {
                throw new InvalidOperationException(
                    $"Container '{consumer.Name}' cannot reference loopback-only '{resource.Name}'. Use AddServiceBusLite for container clients.");
            }
        }
    }

    private static ConfigurationAnnotation Declare(IResourceBuilder<ServiceBusLiteInProcessResource> builder, string name)
    {
        ValidateName(name);
        var config = builder.Resource.Annotations.OfType<ConfigurationAnnotation>().SingleOrDefault();
        if (config is null)
        {
            config = new ConfigurationAnnotation(usesFile: false, filePath: null);
            builder.WithAnnotation(config);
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

    private static object DeliveryProperties(
        int? maxDeliveryCount,
        TimeSpan? lockDuration,
        TimeSpan? defaultMessageTimeToLive,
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

    private static void WireChildLifecycle<TResource>(
        IResourceBuilder<TResource> childBuilder,
        ServiceBusLiteInProcessResource broker,
        InProcessLifecycleHandle lifetimeHandle,
        Func<string> buildExplorerQuery)
        where TResource : IResource
    {
        childBuilder.WithUrls(ctx =>
        {
            if (broker.ExplorerEndpoint is { } explorer &&
                ctx.Resource.Annotations.OfType<ExplorerLinkRequestedAnnotation>().Any())
            {
                AddOrUpdateUrl(
                    ctx.Urls,
                    "Explorer",
                    $"{explorer.GetLeftPart(UriPartial.Authority)}/$explorer/entities?{buildExplorerQuery()}",
                    sortOrder: 10);
            }
        });

        childBuilder.OnInitializeResource(async (res, e, ct) =>
        {
            await lifetimeHandle.EnsureStartedAsync(e.Services, ct).ConfigureAwait(false);
            await e.Eventing.PublishResourceEndpointsAllocatedAsync(
                new ResourceEndpointsAllocatedEvent(res, e.Services), ct).ConfigureAwait(false);
            await lifetimeHandle.EnsureDashboardCoordinatorStartedAsync(
                e.Services.GetRequiredService<DistributedApplicationModel>(),
                e.Notifications,
                e.Services.GetRequiredService<ResourceLoggerService>(),
                ct).ConfigureAwait(false);
        });
    }

    private static void AddOrUpdateUrl(List<ResourceUrlAnnotation> urls, string displayText, string url, int sortOrder)
    {
        urls.RemoveAll(u => string.Equals(u.DisplayText, displayText, StringComparison.OrdinalIgnoreCase));
        urls.Add(new ResourceUrlAnnotation
        {
            Url = url,
            DisplayText = displayText,
            DisplayOrder = sortOrder
        });
    }

    private sealed class InProcessLifecycleAnnotation(InProcessLifecycleHandle handle) : IResourceAnnotation
    {
        public InProcessLifecycleHandle Handle => handle;
    }

    private sealed class ManagementUiAnnotation : IResourceAnnotation
    {
        public bool Enabled { get; set; }
    }

    private sealed class ConfigurationAnnotation(bool usesFile, string? filePath) : IResourceAnnotation
    {
        public bool UsesFile => usesFile;
        public string? FilePath => filePath;
        public HashSet<string> Names { get; } = [with(StringComparer.OrdinalIgnoreCase)];
        public List<object> Queues { get; } = [];
        public List<object> Topics { get; } = [];

        public string Serialize(string name) => JsonSerializer.Serialize(new
        {
            UserConfig = new { Namespaces = new[] { new { Name = name, Queues, Topics } } }
        }, JsonOptions);
    }

    private sealed class InProcessLifecycleHandle(ServiceBusLiteInProcessResource resource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim _gate = new(1, 1);
        private InProcessBrokerRuntime? _runtime;
        private ServiceBusLiteInProcessDashboardCoordinator? _coordinator;
        private int _disposed;

        public async Task EnsureStartedAsync(IServiceProvider services, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_runtime is not null)
            {
                return;
            }

            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (_runtime is not null)
                {
                    return;
                }

                string? configJson = null;
                var config = resource.Annotations.OfType<ConfigurationAnnotation>().SingleOrDefault();
                if (config is not null)
                {
                    configJson = config.UsesFile
                        ? await File.ReadAllTextAsync(config.FilePath!, cancellationToken).ConfigureAwait(false)
                        : config.Serialize(resource.Name);
                }

                var uiEnabled = resource.Annotations.OfType<ManagementUiAnnotation>().SingleOrDefault()?.Enabled == true;
                var logger = services.GetRequiredService<ResourceLoggerService>().GetLogger(resource);

                var runtime = await InProcessBrokerRuntime.StartAsync(
                    configJson,
                    resource.DatabasePath,
                    resource.Clock,
                    uiEnabled,
                    warning => LogBrokerWarning(logger, warning),
                    cancellationToken).ConfigureAwait(false);

                _runtime = runtime;
                resource.AttachRuntime(runtime);

                AllocateEndpoint(resource.AmqpEndpoint.EndpointAnnotation, runtime.AmqpPort);
                AllocateEndpoint(resource.HttpEndpoint.EndpointAnnotation, runtime.HttpPort);

                LogBrokerStarted(logger, resource.Name, runtime.AmqpPort, runtime.HttpPort);
                if (runtime.ExplorerEndpoint is { } explorer && logger.IsEnabled(LogLevel.Information))
                {
                    var authority = explorer.GetLeftPart(UriPartial.Authority);
                    LogExplorerListening(logger, authority);
                }
            }
            finally
            {
                _gate.Release();
            }
        }

        public async Task EnsureDashboardCoordinatorStartedAsync(
            DistributedApplicationModel model,
            ResourceNotificationService notifications,
            ResourceLoggerService loggers,
            CancellationToken cancellationToken)
        {
            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (_coordinator is not null || Volatile.Read(ref _disposed) != 0)
                {
                    return;
                }

                var coordinator = new ServiceBusLiteInProcessDashboardCoordinator(
                    resource, model.Resources, notifications, loggers);
                await coordinator.StartAsync(cancellationToken).ConfigureAwait(false);
                _coordinator = coordinator;
            }
            finally
            {
                _gate.Release();
            }
        }

        private static void AllocateEndpoint(EndpointAnnotation annotation, int port)
        {
            var allocated = new AllocatedEndpoint(annotation, "127.0.0.1", port, $"{port}");
            annotation.AllocatedEndpoint = allocated;
            annotation.AllAllocatedEndpoints.AddOrUpdateAllocatedEndpoint(
                KnownNetworkIdentifiers.LocalhostNetwork,
                new AllocatedEndpoint(annotation, "127.0.0.1", port, EndpointBindingMode.SingleAddress, $"{port}", KnownNetworkIdentifiers.LocalhostNetwork));
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            if (_coordinator is not null)
            {
                await _coordinator.DisposeAsync().ConfigureAwait(false);
                _coordinator = null;
            }

            if (_runtime is not null)
            {
                resource.DetachRuntime(_runtime);
                await _runtime.DisposeAsync().ConfigureAwait(false);
                _runtime = null;
            }

            _gate.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Warning}")]
    private static partial void LogBrokerWarning(ILogger logger, string warning);

    [LoggerMessage(Level = LogLevel.Information, Message = "In-process ServiceBus Lite broker '{Name}' started on 127.0.0.1:{AmqpPort} (AMQP) and 127.0.0.1:{HttpPort} (Admin).")]
    private static partial void LogBrokerStarted(ILogger logger, string name, int amqpPort, int httpPort);

    [LoggerMessage(Level = LogLevel.Information, Message = "Companion Explorer UI listening on {ExplorerUrl}/$explorer/.")]
    private static partial void LogExplorerListening(ILogger logger, string explorerUrl);
}
