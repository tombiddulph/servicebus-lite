using System.Net;
using System.Runtime.ExceptionServices;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Images;
using DotNet.Testcontainers.Networks;
using DotNet.Testcontainers.Volumes;
using Xunit;

namespace ServiceBusLite.Testcontainers;

/// <summary>
/// Reusable xUnit fixture around one locally owned ServiceBus Lite Testcontainer.
/// It publishes dynamic loopback-only AMQP and administration ports, waits for
/// /health readiness, and removes only the container, network and optional volume
/// created by this instance.
/// </summary>
public sealed class ServiceBusLiteFixture : IAsyncLifetime, IAsyncDisposable
{
    public const string OwnerLabel = "org.servicebus-lite.testcontainers.instance";
    public const string RoleLabel = "org.servicebus-lite.testcontainers.role";

    private const ushort ContainerAmqpPort = 5672;
    private const ushort ContainerAdministrationPort = 5300;
    private const string ContainerConfigPath = "/app/Config.json";
    private const string ContainerDataPath = "/data";
    private const string ContainerMetadataPath = "/data/broker.db";

    private readonly ServiceBusLiteFixtureOptions _options;
    private readonly string _instanceId = Guid.NewGuid().ToString("N")[..16];

    private IContainer? _container;
    private INetwork? _network;
    private IVolume? _volume;
    private bool _started;
    private bool _disposed;
    private int _amqpPort;
    private int _administrationPort;

    public ServiceBusLiteFixture()
        : this(new ServiceBusLiteFixtureOptions())
    {
    }

    public ServiceBusLiteFixture(ServiceBusLiteFixtureOptions options)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        ContainerName = $"sbl-fixture-{_instanceId}";
        NetworkName = $"sbl-fixture-{_instanceId}-net";
        VolumeName = options.Storage == ServiceBusLiteStorage.Sqlite
            ? $"sbl-fixture-{_instanceId}-data"
            : null;
    }

    public ServiceBusLiteFixtureOptions Options => _options;
    public string Image => _options.Image;
    public ServiceBusLiteStorage Storage => _options.Storage;
    public string InstanceId => _instanceId;
    public string ContainerName { get; }
    public string NetworkName { get; }
    public string? VolumeName { get; }
    public string? ContainerId => _started && !_disposed ? _container?.Id : null;

    public int AmqpPort => Running(() => _amqpPort);
    public int AdministrationPort => Running(() => _administrationPort);

    public Uri MessagingEndpoint => new($"sb://127.0.0.1:{AmqpPort}");
    public Uri AdministrationEndpoint => new($"http://127.0.0.1:{AdministrationPort}/");

    public string MessagingConnectionString => ConnectionString(AmqpPort);
    public string AdministrationConnectionString => ConnectionString(AdministrationPort);

    public async Task InitializeAsync() => await StartAsync().ConfigureAwait(false);

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_container is not null)
        {
            throw new InvalidOperationException("The fixture has already been started.");
        }

        if (string.IsNullOrWhiteSpace(_options.Image))
        {
            throw new ArgumentException("An image name is required.");
        }

        if (_options.StartupTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(null, "StartupTimeout must be positive.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        string? configPath = null;
        if (_options.ConfigPath is not null)
        {
            configPath = Path.GetFullPath(_options.ConfigPath);
            if (!File.Exists(configPath))
            {
                throw new FileNotFoundException("Config.json was not found.", configPath);
            }
        }

        try
        {
            var network = new NetworkBuilder()
                .WithName(NetworkName)
                .WithDriver(NetworkDriver.Bridge)
                .WithLabel(OwnerLabel, _instanceId)
                .WithLabel(RoleLabel, "network")
                .Build();
            _network = network;
            await network.CreateAsync(cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();

            IVolume? volume = null;
            if (_options.Storage == ServiceBusLiteStorage.Sqlite)
            {
                volume = new VolumeBuilder()
                    .WithName(VolumeName!)
                    .WithLabel(OwnerLabel, _instanceId)
                    .WithLabel(RoleLabel, "volume")
                    .Build();
                _volume = volume;
                await volume.CreateAsync(cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
            }

            var builder = new ContainerBuilder(_options.Image)
                .WithName(ContainerName)
                .WithLabel(OwnerLabel, _instanceId)
                .WithLabel(RoleLabel, "container")
                .WithImagePullPolicy(PullPolicy.Never)
                .WithNetwork(network)
                .WithNetworkAliases("servicebus-lite")
                .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
                .WithEnvironment("SERVICEBUSLITE_UI_ENABLED", "false")
                .WithPortBinding(ContainerAmqpPort, assignRandomHostPort: true)
                .WithPortBinding(ContainerAdministrationPort, assignRandomHostPort: true)
                .WithCreateParameterModifier(parameters =>
                {
                    if (parameters.HostConfig?.PortBindings is not { } portBindings)
                    {
                        return;
                    }

                    foreach (var binding in portBindings.Values.SelectMany(static bindings => bindings))
                    {
                        binding.HostIP = IPAddress.Loopback.ToString();
                    }
                })
                .WithWaitStrategy(Wait.ForUnixContainer()
                    .UntilHttpRequestIsSucceeded(
                        request => request
                            .ForPort(ContainerAdministrationPort)
                            .ForPath("/health")
                            .ForStatusCode(HttpStatusCode.OK)
                            .ForResponseMessageMatching(IsReadyAsync),
                        strategy => strategy
                            .WithTimeout(_options.StartupTimeout)
                            .WithInterval(TimeSpan.FromMilliseconds(100))));

            if (configPath is not null)
            {
                builder = builder
                    .WithBindMount(configPath, ContainerConfigPath, AccessMode.ReadOnly)
                    .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ContainerConfigPath);
            }

            if (volume is not null)
            {
                builder = builder
                    .WithVolumeMount(volume, ContainerDataPath)
                    .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", ContainerMetadataPath);
            }

            var container = builder.Build();
            _container = container;
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();

            var amqpPort = container.GetMappedPublicPort(ContainerAmqpPort);
            var administrationPort = container.GetMappedPublicPort(ContainerAdministrationPort);
            if (amqpPort == 0 || administrationPort == 0 || amqpPort == administrationPort)
            {
                throw new InvalidOperationException(
                    $"Unexpected mapped ports for '{ContainerName}': AMQP {amqpPort}, administration {administrationPort}.");
            }

            _amqpPort = amqpPort;
            _administrationPort = administrationPort;
            _started = true;
        }
        catch (OperationCanceledException)
        {
            await IgnoreCleanupErrorsAsync().ConfigureAwait(false);
            _disposed = true;
            throw;
        }
        catch (Exception ex)
        {
            await IgnoreCleanupErrorsAsync().ConfigureAwait(false);
            _disposed = true;
            throw new InvalidOperationException(
                $"ServiceBus Lite fixture '{ContainerName}' failed to start from image '{_options.Image}'.", ex);
        }
    }

    public ServiceBusClient CreateMessagingClient() => new(MessagingConnectionString, new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions
        {
            MaxRetries = 0,
            TryTimeout = TimeSpan.FromSeconds(10)
        }
    });

    public ServiceBusAdministrationClient CreateAdministrationClient() =>
        new(AdministrationConnectionString);

    public HttpClient CreateHttpClient() => new() { BaseAddress = AdministrationEndpoint };

    public async Task DisposeAsync()
    {
        if (_disposed && _container is null && _network is null && _volume is null)
        {
            return;
        }

        _disposed = true;
        _started = false;
        await CleanupAsync().ConfigureAwait(false);
    }

    ValueTask IAsyncDisposable.DisposeAsync() => new(DisposeAsync());

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private T Running<T>(Func<T> read)
    {
        if (!_started || _disposed || _container is null)
        {
            throw new InvalidOperationException("The fixture is not running.");
        }

        return read();
    }

    private static async Task<bool> IsReadyAsync(HttpResponseMessage response)
    {
        if (response.StatusCode != HttpStatusCode.OK)
        {
            return false;
        }

        var body = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        return body.Trim() == """{"ready":true}""";
    }

    private async Task CleanupAsync()
    {
        List<Exception>? errors = null;
        var container = Interlocked.Exchange(ref _container, null);
        if (container is not null)
        {
            try
            {
                await container.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                (errors ??= []).Add(ex);
            }
        }

        var volume = Interlocked.Exchange(ref _volume, null);
        if (volume is not null)
        {
            try
            {
                await volume.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                (errors ??= []).Add(ex);
            }
        }

        var network = Interlocked.Exchange(ref _network, null);
        if (network is not null)
        {
            try
            {
                await network.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                (errors ??= []).Add(ex);
            }
        }

        if (errors is { Count: 1 })
        {
            ExceptionDispatchInfo.Capture(errors[0]).Throw();
        }

        if (errors is { Count: > 1 })
        {
            throw new AggregateException(errors);
        }
    }

    private async Task IgnoreCleanupErrorsAsync()
    {
        try
        {
            await CleanupAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Preserve the original startup or cancellation exception.
        }
    }
}
