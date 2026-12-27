using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;
using Xunit.Sdk;

namespace ServiceBusLite.Conformance.Differential;

public enum DifferentialTargetKind
{
    Memory,
    Sqlite,
    MicrosoftEmulator,
    Azure
}

internal interface IDifferentialAdmin : IAsyncDisposable
{
    Task CreateQueueAsync(CreateQueueOptions options, CancellationToken cancellationToken);
    Task CreateTopicAsync(CreateTopicOptions options, CancellationToken cancellationToken);
    Task CreateSubscriptionAsync(CreateSubscriptionOptions options, CancellationToken cancellationToken);
    Task<bool> HasQueuesAsync(CancellationToken cancellationToken);
    Task<bool> HasTopicsAsync(CancellationToken cancellationToken);
    Task DeleteQueueAsync(string name, CancellationToken cancellationToken);
    Task DeleteTopicAsync(string name, CancellationToken cancellationToken);
}

internal sealed class ServiceBusDifferentialAdmin(ServiceBusAdministrationClient client) : IDifferentialAdmin
{
    private readonly ServiceBusAdministrationClient _client = client;

    public async Task CreateQueueAsync(CreateQueueOptions options, CancellationToken cancellationToken) =>
        await _client.CreateQueueAsync(options, cancellationToken);

    public async Task CreateTopicAsync(CreateTopicOptions options, CancellationToken cancellationToken) =>
        await _client.CreateTopicAsync(options, cancellationToken);

    public async Task CreateSubscriptionAsync(
        CreateSubscriptionOptions options,
        CancellationToken cancellationToken) =>
        await _client.CreateSubscriptionAsync(options, cancellationToken);

    public async Task<bool> HasQueuesAsync(CancellationToken cancellationToken)
    {
        await foreach (var _ in _client.GetQueuesAsync(cancellationToken))
        {
            return true;
        }

        return false;
    }

    public async Task<bool> HasTopicsAsync(CancellationToken cancellationToken)
    {
        await foreach (var _ in _client.GetTopicsAsync(cancellationToken))
        {
            return true;
        }

        return false;
    }

    public async Task DeleteQueueAsync(string name, CancellationToken cancellationToken) =>
        await _client.DeleteQueueAsync(name, cancellationToken);

    public async Task DeleteTopicAsync(string name, CancellationToken cancellationToken) =>
        await _client.DeleteTopicAsync(name, cancellationToken);

    public async ValueTask DisposeAsync()
    {
        if (_client is IAsyncDisposable asyncDisposable)
        {
            await asyncDisposable.DisposeAsync();
        }
        else if (_client is IDisposable disposable)
        {
            disposable.Dispose();
        }
    }
}

/// <summary>
/// One isolated broker view for a differential scenario. Local targets own an in-process
/// loopback host backed by memory or a temporary SQLite file. Reference targets connect only
/// after explicit opt-in and preflight an empty, dedicated target. Every created entity is
/// uniquely named for this run and tracked for test-owned cleanup.
/// </summary>
public sealed class DifferentialTarget : IAsyncDisposable
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan CleanupTimeout = TimeSpan.FromSeconds(15);
    private readonly List<(bool IsTopic, string Name)> _owned = [];
    private readonly AmqpHost? _host;
    private readonly QueueMetadataStore? _store;
    private readonly QueueAdministrationServer? _adminServer;
    private readonly DirectoryInfo? _directory;
    private readonly string? _messagingConnectionString;
    private readonly string? _administrationConnectionString;
    private IDifferentialAdmin? _admin;
    private bool _disposed;

    private DifferentialTarget(
        DifferentialTargetKind kind,
        string runId,
        TimeSpan scenarioTimeout,
        AmqpHost? host = null,
        QueueMetadataStore? store = null,
        QueueAdministrationServer? adminServer = null,
        DirectoryInfo? directory = null,
        string? messagingConnectionString = null,
        string? administrationConnectionString = null,
        IDifferentialAdmin? admin = null)
    {
        Kind = kind;
        RunId = runId;
        ScenarioTimeout = scenarioTimeout;
        _host = host;
        _store = store;
        _adminServer = adminServer;
        _directory = directory;
        _messagingConnectionString = messagingConnectionString;
        _administrationConnectionString = administrationConnectionString;
        _admin = admin;
    }

    public DifferentialTargetKind Kind { get; }
    public string RunId { get; }
    public TimeSpan ScenarioTimeout { get; }
    public bool IsReference => Kind is DifferentialTargetKind.MicrosoftEmulator or DifferentialTargetKind.Azure;

    public static async Task<DifferentialTarget> StartLocalAsync(bool durable, CancellationToken cancellationToken)
    {
        var runId = NewRunId();
        var directory = durable ? Directory.CreateTempSubdirectory("servicebus-lite-differential-") : null;
        var store = new QueueMetadataStore(durable ? Path.Combine(directory!.FullName, "broker.db") : null);
        AmqpHost? host = null;
        QueueAdministrationServer? adminServer = null;
        var port = 0;
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                port = GetFreeLoopbackPort();
                var candidate = new AmqpHost(port, store);
                try
                {
                    candidate.Start();
                    host = candidate;
                    break;
                }
                catch (SocketException) when (attempt < 4)
                {
                    candidate.Dispose();
                }
                catch
                {
                    candidate.Dispose();
                    throw;
                }
            }
            adminServer = await QueueAdministrationServer.StartAsync(
                store, cancellationToken, isReady: () => host?.IsReady == true);
            return new DifferentialTarget(
                durable ? DifferentialTargetKind.Sqlite : DifferentialTargetKind.Memory,
                runId,
                TimeSpan.FromSeconds(30),
                host,
                store,
                adminServer,
                directory,
                ConnectionString(port),
                ConnectionString(adminServer.Port));
        }
        catch
        {
            if (adminServer is not null)
            {
                await adminServer.DisposeAsync();
            }

            host?.Dispose();
            store.Dispose();
            directory?.Delete(recursive: true);

            throw;
        }
    }

    public static async Task<DifferentialTarget> StartReferenceAsync(
        ReferenceTargetConfiguration configuration,
        CancellationToken cancellationToken)
    {
        var kind = configuration.Kind == ReferenceTargetKind.Azure
            ? DifferentialTargetKind.Azure
            : DifferentialTargetKind.MicrosoftEmulator;
        var target = new DifferentialTarget(
            kind,
            NewRunId(),
            configuration.ScenarioTimeout,
            messagingConnectionString: configuration.MessagingConnectionString,
            administrationConnectionString: configuration.AdministrationConnectionString);
        try
        {
            using var preflight = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, preflight.Token);
            await target.EnsureEmptyDedicatedReferenceTargetAsync(linked.Token);
            return target;
        }
        catch
        {
            await target.DisposeAsync();
            throw;
        }
    }

    public ServiceBusClient CreateClient() => new(Messaging(), new ServiceBusClientOptions
    {
        TransportType = ServiceBusTransportType.AmqpTcp,
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
    });

    public ServiceBusAdministrationClient CreateAdmin() => new(Administration(), new ServiceBusAdministrationClientOptions
    {
        Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout }
    });

    public string EntityName(string suffix) => $"sbl-diff-{RunId}-{suffix}";

    public async Task<string> CreateQueueAsync(
        string suffix,
        Action<CreateQueueOptions>? configure,
        CancellationToken cancellationToken)
    {
        var name = EntityName(suffix);
        var options = new CreateQueueOptions(name);
        configure?.Invoke(options);
        // Ownership starts only after the server confirms creation. On conflict, timeout,
        // cancellation or a lost/ambiguous reply, cleanup must not delete this name.
        await Admin.CreateQueueAsync(options, cancellationToken);
        _owned.Add((false, name));
        return name;
    }

    public async Task<string> CreateTopicAsync(string suffix, CancellationToken cancellationToken)
    {
        var name = EntityName(suffix);
        // Ownership starts only after the server confirms creation. On conflict, timeout,
        // cancellation or a lost/ambiguous reply, cleanup must not delete this name.
        await Admin.CreateTopicAsync(new CreateTopicOptions(name), cancellationToken);
        _owned.Add((true, name));
        return name;
    }

    public async Task CreateSubscriptionAsync(
        string topic,
        string subscription,
        Action<CreateSubscriptionOptions>? configure,
        CancellationToken cancellationToken)
    {
        var options = new CreateSubscriptionOptions(topic, subscription);
        configure?.Invoke(options);
        await Admin.CreateSubscriptionAsync(options, cancellationToken);
    }

    internal static DifferentialTarget CreateReferenceForTest(ReferenceTargetKind kind, IDifferentialAdmin admin) =>
        new(
            kind == ReferenceTargetKind.Azure ? DifferentialTargetKind.Azure : DifferentialTargetKind.MicrosoftEmulator,
            NewRunId(),
            TimeSpan.FromSeconds(10),
            admin: admin);

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        if (IsReference)
        {
            try
            {
                await CleanupReferenceAsync();
            }
            finally
            {
                if (_admin is not null)
                {
                    await _admin.DisposeAsync();
                }
            }

            return;
        }

        if (_adminServer is not null)
        {
            await _adminServer.DisposeAsync();
        }

        _host?.Dispose();
        _store?.Dispose();
        if (_admin is not null)
        {
            await _admin.DisposeAsync();
        }

        if (_directory is not null)
        {
            try
            {
                _directory.Delete(recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    private IDifferentialAdmin Admin =>
        _admin ??= new ServiceBusDifferentialAdmin(CreateAdmin());

    internal async Task EnsureEmptyDedicatedReferenceTargetAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (await Admin.HasQueuesAsync(cancellationToken))
            {
                throw new ReferenceTargetConfigurationException(
                    "Reference target is not an empty dedicated namespace or emulator; existing queues were found, so no resources were created.");
            }
            if (await Admin.HasTopicsAsync(cancellationToken))
            {
                throw new ReferenceTargetConfigurationException(
                    "Reference target is not an empty dedicated namespace or emulator; existing topics were found, so no resources were created.");
            }
        }
        catch (ReferenceTargetConfigurationException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new ReferenceTargetConfigurationException(
                "Reference target preflight timed out; use a reachable, dedicated, empty target and retry.");
        }
        catch (Exception)
        {
            throw new ReferenceTargetConfigurationException(
                "Reference target preflight could not verify an empty dedicated namespace or emulator; SDK details are withheld to avoid printing endpoints or credentials.");
        }
    }

    private async Task CleanupReferenceAsync()
    {
        if (_admin is null || _owned.Count == 0)
        {
            return;
        }

        using var cleanup = new CancellationTokenSource(CleanupTimeout);
        var failed = false;
        for (var index = _owned.Count - 1; index >= 0; index--)
        {
            var (isTopic, name) = _owned[index];
            try
            {
                if (isTopic)
                {
                    await _admin.DeleteTopicAsync(name, cleanup.Token);
                }
                else
                {
                    await _admin.DeleteQueueAsync(name, cleanup.Token);
                }
            }
            catch (ServiceBusException exception) when (
                exception.Reason == ServiceBusFailureReason.MessagingEntityNotFound)
            {
            }
            catch (Exception)
            {
                failed = true;
            }
        }
        if (failed)
        {
            throw new XunitException(
                "Reference target cleanup could not verify deletion of one or more test-owned entities; SDK details are withheld.");
        }
    }

    private string Messaging() => _messagingConnectionString ??
        throw new InvalidOperationException("Differential target is missing a messaging connection string.");

    private string Administration() => _administrationConnectionString ??
        throw new InvalidOperationException("Differential target is missing an administration connection string.");

    private static string NewRunId() => Guid.NewGuid().ToString("N")[..12];

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal static class OutcomeAssert
{
    public static void Within(TimeSpan actual, TimeSpan expected, TimeSpan tolerance, string what)
    {
        var difference = (actual - expected).Duration();
        Assert.True(difference <= tolerance,
            $"{what} differed from the expected value by {difference.TotalMilliseconds:F0} ms (tolerance {tolerance.TotalMilliseconds:F0} ms).");
    }

    public static void Within(DateTimeOffset actual, DateTimeOffset expected, TimeSpan tolerance, string what) =>
        Within(actual - expected, TimeSpan.Zero, tolerance, what);

    public static async Task<ServiceBusException> FailureAsync(
        Func<Task> operation,
        ServiceBusFailureReason expectedReason)
    {
        var exception = await Assert.ThrowsAsync<ServiceBusException>(operation);
        Assert.Equal(expectedReason, exception.Reason);
        return exception;
    }

    public static async Task<ServiceBusReceivedMessage> ReceiveAsync(
        ServiceBusReceiver receiver,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        var message = await receiver.ReceiveMessageAsync(timeout, cancellationToken);
        Assert.NotNull(message);
        return message;
    }
}
