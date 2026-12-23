using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Xml.Linq;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aspire.Hosting;

internal static class ServiceBusLiteEntityMonitor
{
    private static readonly XNamespace AtomNamespace = "http://www.w3.org/2005/Atom";
    private static readonly XNamespace ServiceBusNamespace = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(2);
    private static readonly HttpClient SharedHttpClient = new(new SocketsHttpHandler
    {
        PooledConnectionLifetime = TimeSpan.FromMinutes(2)
    });

#pragma warning disable IDE0028
    private static readonly HashSet<string> LivePropertyNames = new(StringComparer.Ordinal)
    {
        "ActiveMessages",
        "DeadLetterMessages",
        "ScheduledMessages",
        "Status"
    };
#pragma warning restore IDE0028

    public static void TrackEntity(
        IDistributedApplicationBuilder builder,
        IServiceBusLiteBrokerResource broker,
        IResource entity,
        string relativeAtomPath)
    {
        var monitor = EnsureMonitor(builder, broker);
        monitor.Entities.Add(new TrackedEntity(entity, relativeAtomPath));
    }

    public static void AttachQueueCommands(IResourceBuilder<ServiceBusLiteQueueResource> builder)
    {
        if (builder.Resource.Annotations.OfType<DashboardCommandsAnnotation>().Any())
        {
            return;
        }

        builder.WithAnnotation(new DashboardCommandsAnnotation());
        AddPauseAndResumeCommands(
            builder,
            builder.Resource.Broker,
            QueueAtomPath(builder.Resource));
    }

    public static void AttachSubscriptionCommands(IResourceBuilder<ServiceBusLiteSubscriptionResource> builder)
    {
        if (builder.Resource.Annotations.OfType<DashboardCommandsAnnotation>().Any())
        {
            return;
        }

        builder.WithAnnotation(new DashboardCommandsAnnotation());
        AddPauseAndResumeCommands(
            builder,
            builder.Resource.Broker,
            SubscriptionAtomPath(builder.Resource));
    }

    public static string QueueAtomPath(ServiceBusLiteQueueResource queue) =>
        Uri.EscapeDataString(queue.EntityName);

    public static string TopicAtomPath(ServiceBusLiteTopicResource topic) =>
        Uri.EscapeDataString(topic.EntityName);

    public static string SubscriptionAtomPath(ServiceBusLiteSubscriptionResource subscription) =>
        $"{Uri.EscapeDataString(subscription.Parent.EntityName)}/Subscriptions/{Uri.EscapeDataString(subscription.EntityName)}";

    private static void AddPauseAndResumeCommands<TResource>(
        IResourceBuilder<TResource> builder,
        IServiceBusLiteBrokerResource broker,
        string relativeAtomPath)
        where TResource : IResource
    {
        builder.WithCommand(
            name: "sbl-pause-receives",
            displayName: "Pause Receives",
            executeCommand: context => SetEntityStatusAsync(
                builder.Resource,
                broker,
                relativeAtomPath,
                "ReceiveDisabled",
                context.Services,
                context.CancellationToken),
            commandOptions: new CommandOptions
            {
                Description = "Pauses message receives by setting entity Status to ReceiveDisabled.",
                IconName = "Pause",
                UpdateState = context => GetCommandState(context.ResourceSnapshot, pauseCommand: true)
            });

        builder.WithCommand(
            name: "sbl-resume",
            displayName: "Resume",
            executeCommand: context => SetEntityStatusAsync(
                builder.Resource,
                broker,
                relativeAtomPath,
                "Active",
                context.Services,
                context.CancellationToken),
            commandOptions: new CommandOptions
            {
                Description = "Resumes message processing by setting entity Status to Active.",
                IconName = "Play",
                UpdateState = context => GetCommandState(context.ResourceSnapshot, pauseCommand: false)
            });
    }

    private static ResourceCommandState GetCommandState(CustomResourceSnapshot snapshot, bool pauseCommand)
    {
        if (!string.Equals(snapshot.State?.Text, KnownResourceStates.Running, StringComparison.Ordinal))
        {
            return ResourceCommandState.Disabled;
        }

        var status = snapshot.Properties
            .FirstOrDefault(p => string.Equals(p.Name, "Status", StringComparison.Ordinal))
            ?.Value as string;
        if (string.IsNullOrWhiteSpace(status))
        {
            return ResourceCommandState.Enabled;
        }

        if (pauseCommand)
        {
            return string.Equals(status, "ReceiveDisabled", StringComparison.OrdinalIgnoreCase)
                ? ResourceCommandState.Disabled
                : ResourceCommandState.Enabled;
        }

        return string.Equals(status, "Active", StringComparison.OrdinalIgnoreCase)
            ? ResourceCommandState.Disabled
            : ResourceCommandState.Enabled;
    }

    private static EntityMonitorAnnotation EnsureMonitor(
        IDistributedApplicationBuilder builder,
        IServiceBusLiteBrokerResource broker)
    {
        if (broker.TryGetLastAnnotation<EntityMonitorAnnotation>(out var existing))
        {
            return existing;
        }

        var monitor = new EntityMonitorAnnotation();
        broker.Annotations.Add(monitor);

        builder.Eventing.Subscribe<ResourceReadyEvent>(broker, async (e, ct) =>
        {
            var notifications = e.Services.GetRequiredService<ResourceNotificationService>();
            var lifetime = e.Services.GetRequiredService<IHostApplicationLifetime>();

            foreach (var entry in monitor.Entities)
            {
                await notifications.PublishUpdateAsync(entry.Resource, snapshot => snapshot with
                {
                    State = KnownResourceStates.Running
                }).ConfigureAwait(false);
            }

            var pollCts = monitor.ResetPollingToken(lifetime.ApplicationStopping);
            _ = Task.Run(() => PollLoopAsync(broker, monitor, notifications, pollCts.Token), pollCts.Token);
        });

        builder.Eventing.Subscribe<ResourceStoppedEvent>(broker, async (e, ct) =>
        {
            monitor.CancelPolling();
            var notifications = e.Services.GetRequiredService<ResourceNotificationService>();
            var state = e.ResourceEvent.Snapshot.State ?? KnownResourceStates.Exited;
            foreach (var entry in monitor.Entities)
            {
                await notifications.PublishUpdateAsync(entry.Resource, snapshot => snapshot with
                {
                    State = state
                }).ConfigureAwait(false);
            }
        });

        return monitor;
    }

    private static async Task PollLoopAsync(
        IServiceBusLiteBrokerResource broker,
        EntityMonitorAnnotation monitor,
        ResourceNotificationService notifications,
        CancellationToken cancellationToken)
    {
        try
        {
            await PollOnceAsync(broker, monitor, notifications, cancellationToken).ConfigureAwait(false);
            using var timer = new PeriodicTimer(PollInterval);
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                await PollOnceAsync(broker, monitor, notifications, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Expected on shutdown or broker stop.
        }
        catch (Exception)
        {
            // Never surface background polling failures during shutdown.
        }
    }

    private static async Task PollOnceAsync(
        IServiceBusLiteBrokerResource broker,
        EntityMonitorAnnotation monitor,
        ResourceNotificationService notifications,
        CancellationToken cancellationToken)
    {
        if (!TryGetBrokerBaseUri(broker, out var baseUri))
        {
            return;
        }

        foreach (var entry in monitor.Entities)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var uri = new Uri(baseUri, $"{entry.RelativeAtomPath}?api-version=2021-05");
                using var response = await SharedHttpClient.GetAsync(uri, cancellationToken).ConfigureAwait(false);
                if (!response.IsSuccessStatusCode)
                {
                    continue;
                }

                var xml = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                var details = ParseAtomDetails(xml);
                await notifications.PublishUpdateAsync(entry.Resource, snapshot => ApplyDetails(snapshot, details))
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (ex is HttpRequestException or SocketException or InvalidOperationException)
            {
                // Transient failure while broker is starting, stopping, or unreachable.
            }
        }
    }

    internal static async Task<ExecuteCommandResult> SetEntityStatusAsync(
        IResource entity,
        IServiceBusLiteBrokerResource broker,
        string relativeAtomPath,
        string targetStatus,
        IServiceProvider services,
        CancellationToken cancellationToken)
    {
        if (!TryGetBrokerBaseUri(broker, out var baseUri))
        {
            return CommandResults.Failure("Broker HTTP endpoint is not allocated.");
        }

        try
        {
            var uri = new Uri(baseUri, $"{relativeAtomPath}?api-version=2021-05");
            using var getResponse = await SharedHttpClient.GetAsync(uri, cancellationToken).ConfigureAwait(false);
            if (!getResponse.IsSuccessStatusCode)
            {
                return CommandResults.Failure($"Failed to read entity metadata ({(int)getResponse.StatusCode}).");
            }

            var currentXml = await getResponse.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
            var document = XDocument.Parse(currentXml);
            var description = document.Root?
                .Element(AtomNamespace + "content")?
                .Elements()
                .FirstOrDefault(el => el.Name.Namespace == ServiceBusNamespace);
            if (description is null)
            {
                return CommandResults.Failure("Entity Atom response did not contain a Service Bus description.");
            }

            description.Elements(ServiceBusNamespace + "MessageCount").Remove();
            description.Elements(ServiceBusNamespace + "CountDetails").Remove();
            description.SetElementValue(ServiceBusNamespace + "Status", targetStatus);

            using var putRequest = new HttpRequestMessage(HttpMethod.Put, uri)
            {
                Content = new StringContent(document.ToString(SaveOptions.DisableFormatting), Encoding.UTF8, "application/atom+xml")
            };
            putRequest.Headers.TryAddWithoutValidation("If-Match", "*");
            using var putResponse = await SharedHttpClient.SendAsync(putRequest, cancellationToken).ConfigureAwait(false);
            if (!putResponse.IsSuccessStatusCode)
            {
                return CommandResults.Failure($"Failed to update entity status ({(int)putResponse.StatusCode}).");
            }

            var updatedXml = await putResponse.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
            var details = string.IsNullOrWhiteSpace(updatedXml)
                ? new AtomEntityDetails(targetStatus, null, null, null)
                : ParseAtomDetails(updatedXml) with { Status = targetStatus };

            if (services.GetService<ResourceNotificationService>() is { } notifications)
            {
                await notifications.PublishUpdateAsync(entity, snapshot => ApplyDetails(snapshot, details))
                    .ConfigureAwait(false);
            }

            return CommandResults.Success();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return CommandResults.Canceled();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return CommandResults.Failure(ex.Message);
        }
    }

    private static bool TryGetBrokerBaseUri(IServiceBusLiteBrokerResource broker, out Uri baseUri)
    {
        var http = broker is ContainerResource container
            ? container.GetEndpoint(broker.HttpEndpoint.EndpointName, KnownNetworkIdentifiers.LocalhostNetwork)
            : broker.HttpEndpoint;
        if (!http.IsAllocated || http.Port <= 0)
        {
            http = broker.HttpEndpoint;
        }

        if (http.IsAllocated && http.Port > 0)
        {
            baseUri = new Uri($"http://localhost:{http.Port}/");
            return true;
        }

        baseUri = null!;
        return false;
    }

    private static AtomEntityDetails ParseAtomDetails(string xml)
    {
        var document = XDocument.Parse(xml);
        var description = document.Root?
            .Element(AtomNamespace + "content")?
            .Elements()
            .FirstOrDefault(el => el.Name.Namespace == ServiceBusNamespace);
        if (description is null)
        {
            return default;
        }

        var status = description.Element(ServiceBusNamespace + "Status")?.Value;
        var counts = description.Element(ServiceBusNamespace + "CountDetails");
        return new AtomEntityDetails(
            status,
            ParseCount(counts?.Element(ServiceBusNamespace + "ActiveMessageCount")),
            ParseCount(counts?.Element(ServiceBusNamespace + "DeadLetterMessageCount")),
            ParseCount(counts?.Element(ServiceBusNamespace + "ScheduledMessageCount")));
    }

    private static long? ParseCount(XElement? element) =>
        element is not null && long.TryParse(element.Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    private static CustomResourceSnapshot ApplyDetails(CustomResourceSnapshot snapshot, AtomEntityDetails details)
    {
        var properties = snapshot.Properties
            .Where(p => !LivePropertyNames.Contains(p.Name))
            .ToList();

        if (details.ActiveMessages is { } active)
        {
            properties.Add(new ResourcePropertySnapshot("ActiveMessages", active) { DisplayName = "Active Messages" });
        }

        if (details.DeadLetterMessages is { } deadLetter)
        {
            properties.Add(new ResourcePropertySnapshot("DeadLetterMessages", deadLetter) { DisplayName = "Dead-Letter Messages" });
        }

        if (details.ScheduledMessages is { } scheduled)
        {
            properties.Add(new ResourcePropertySnapshot("ScheduledMessages", scheduled) { DisplayName = "Scheduled Messages" });
        }

        if (!string.IsNullOrWhiteSpace(details.Status))
        {
            properties.Add(new ResourcePropertySnapshot("Status", details.Status) { DisplayName = "Status" });
        }

        return snapshot with
        {
            State = KnownResourceStates.Running,
            Properties = [.. properties]
        };
    }

    private readonly record struct AtomEntityDetails(
        string? Status,
        long? ActiveMessages,
        long? DeadLetterMessages,
        long? ScheduledMessages);

    private sealed record TrackedEntity(IResource Resource, string RelativeAtomPath);

    private sealed class DashboardCommandsAnnotation : IResourceAnnotation;

    private sealed class EntityMonitorAnnotation : IResourceAnnotation
    {
        private readonly object _gate = new();
        private CancellationTokenSource? _pollingCts;

        public List<TrackedEntity> Entities { get; } = [];

        public CancellationTokenSource ResetPollingToken(CancellationToken applicationStopping)
        {
            lock (_gate)
            {
                _pollingCts?.Cancel();
                _pollingCts?.Dispose();
                _pollingCts = CancellationTokenSource.CreateLinkedTokenSource(applicationStopping);
                return _pollingCts;
            }
        }

        public void CancelPolling()
        {
            lock (_gate)
            {
                _pollingCts?.Cancel();
                _pollingCts?.Dispose();
                _pollingCts = null;
            }
        }
    }
}
