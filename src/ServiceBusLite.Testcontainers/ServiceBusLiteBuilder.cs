using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Images;

namespace ServiceBusLite.Testcontainers;

/// <summary>Builds a Service Bus Lite container.</summary>
public sealed class ServiceBusLiteBuilder : ContainerBuilder<ServiceBusLiteBuilder, ServiceBusLiteContainer, ServiceBusLiteConfiguration>
{
    /// <summary>The default image tag.</summary>
    public const string DefaultImageTag = "0.3.0-preview.1";

    /// <summary>The default image.</summary>
    public const string DefaultImage = "ghcr.io/tombiddulph/servicebus-lite:" + DefaultImageTag;

    /// <summary>The container's AMQP port.</summary>
    public const ushort AmqpPort = 5672;

    /// <summary>The container's administration port.</summary>
    public const ushort AdministrationPort = 5300;

    /// <summary>The path to the mapped configuration file.</summary>
    public const string ContainerConfigPath = "/app/Config.json";

    /// <summary>Initialises a builder using the default image.</summary>
    public ServiceBusLiteBuilder()
        : this(DefaultImage)
    {
    }

    /// <summary>Initialises a builder using an image name.</summary>
    /// <param name="image">The image name.</param>
    /// <exception cref="ArgumentNullException"><paramref name="image" /> is <see langword="null" />.</exception>
    /// <exception cref="ArgumentException"><paramref name="image" /> is empty or whitespace.</exception>
    public ServiceBusLiteBuilder(string image)
        : this(CreateImage(image))
    {
    }

    /// <summary>Initialises a builder using an image.</summary>
    /// <param name="image">The image.</param>
    /// <exception cref="ArgumentNullException"><paramref name="image" /> is <see langword="null" />.</exception>
    public ServiceBusLiteBuilder(IImage image)
        : this(new ServiceBusLiteConfiguration())
    {
        ArgumentNullException.ThrowIfNull(image);
        DockerResourceConfiguration = Init().WithImage(image).DockerResourceConfiguration;
    }

    private ServiceBusLiteBuilder(ServiceBusLiteConfiguration resourceConfiguration)
        : base(resourceConfiguration)
    {
        DockerResourceConfiguration = resourceConfiguration;
    }

    /// <inheritdoc />
    protected override ServiceBusLiteConfiguration DockerResourceConfiguration { get; }

    /// <inheritdoc />
    public override ServiceBusLiteContainer Build()
    {
        ServiceBusLiteBuilder configured = this;
        if (DockerResourceConfiguration.ConfigBytes is { } configBytes)
        {
            configured = configured.WithResourceMapping(
                configBytes,
                FilePath.Of(ContainerConfigPath),
                fileMode: UnixFileModes.UserRead | UnixFileModes.GroupRead | UnixFileModes.OtherRead);
        }

        string? hostOverride = !string.IsNullOrWhiteSpace(TestcontainersSettings.DockerHostOverride)
            ? TestcontainersSettings.DockerHostOverride
            : Environment.GetEnvironmentVariable("TESTCONTAINERS_HOST_OVERRIDE");

        if (ResolveLoopbackHostIp(
            configured.DockerResourceConfiguration.DockerEndpointAuthConfig?.Endpoint,
            hostOverride,
            File.Exists("/.dockerenv")) is { } loopbackHostIp)
        {
            configured = configured.WithCreateParameterModifier(parameters =>
                BindUnsetHostIpsToLoopback(parameters, loopbackHostIp));
        }

        configured.Validate();
        return new ServiceBusLiteContainer(configured.DockerResourceConfiguration);
    }

    /// <summary>Copies a configuration file snapshot into the container at <see cref="ContainerConfigPath" />.</summary>
    /// <param name="filePath">The local file path.</param>
    /// <returns>A configured builder.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="filePath" /> is <see langword="null" />.</exception>
    /// <exception cref="ArgumentException"><paramref name="filePath" /> is empty or whitespace, or the file content is empty or whitespace.</exception>
    /// <exception cref="FileNotFoundException">The file at <paramref name="filePath" /> does not exist.</exception>
    public ServiceBusLiteBuilder WithConfigFile(string filePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filePath);
        string fullPath = Path.GetFullPath(filePath);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException("Configuration file not found.", fullPath);
        }

        byte[] bytes = File.ReadAllBytes(fullPath);
        if (string.IsNullOrWhiteSpace(Encoding.UTF8.GetString(bytes)))
        {
            throw new ArgumentException("Configuration file cannot be empty or whitespace.", nameof(filePath));
        }

        return WithConfigBytes(bytes);
    }

    /// <summary>Copies inline JSON configuration into the container at <see cref="ContainerConfigPath" />.</summary>
    /// <param name="configJson">The configuration JSON.</param>
    /// <returns>A configured builder.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configJson" /> is <see langword="null" />.</exception>
    /// <exception cref="ArgumentException"><paramref name="configJson" /> is empty or whitespace.</exception>
    public ServiceBusLiteBuilder WithConfigJson(string configJson)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(configJson);
        return WithConfigBytes(Encoding.UTF8.GetBytes(configJson));
    }

    /// <summary>Uses a locally built image without pulling it from a registry.</summary>
    /// <param name="tag">The local image tag. Defaults to <c>local</c>.</param>
    /// <returns>A configured builder.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="tag" /> is <see langword="null" />.</exception>
    /// <exception cref="ArgumentException"><paramref name="tag" /> is empty or whitespace.</exception>
    public ServiceBusLiteBuilder WithLocalImage(string tag = "local")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tag);
        return WithImage($"servicebus-lite:{tag}").WithImagePullPolicy(PullPolicy.Never);
    }

    /// <inheritdoc />
    protected override ServiceBusLiteBuilder Init() => base.Init()
        .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
        .WithPortBinding(AmqpPort, true)
        .WithPortBinding(AdministrationPort, true)
        .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(request => request
            .ForPort(AdministrationPort)
            .ForPath("/health")
            .WithHeader("Host", "localhost")
            .ForStatusCode(HttpStatusCode.OK)
            .ForResponseMessageMatching(IsReadyAsync)));

    /// <inheritdoc />
    protected override ServiceBusLiteBuilder Clone(IResourceConfiguration<CreateContainerParameters> resourceConfiguration) =>
        Merge(DockerResourceConfiguration, new ServiceBusLiteConfiguration(resourceConfiguration));

    /// <inheritdoc />
    protected override ServiceBusLiteBuilder Clone(IContainerConfiguration resourceConfiguration) =>
        Merge(DockerResourceConfiguration, new ServiceBusLiteConfiguration(resourceConfiguration));

    /// <inheritdoc />
    protected override ServiceBusLiteBuilder Merge(ServiceBusLiteConfiguration oldValue, ServiceBusLiteConfiguration newValue) =>
        new(new ServiceBusLiteConfiguration(oldValue, newValue));

    internal static string? ResolveLoopbackHostIp(Uri? dockerEndpoint, string? hostOverride, bool runningInContainer)
    {
        if (runningInContainer)
        {
            return null;
        }

        if (!string.IsNullOrWhiteSpace(hostOverride))
        {
            return ResolveLoopbackAddress(hostOverride.Trim());
        }

        if (dockerEndpoint is null)
        {
            return IPAddress.Loopback.ToString();
        }

        if (dockerEndpoint.Scheme.Equals("unix", StringComparison.OrdinalIgnoreCase) ||
            dockerEndpoint.Scheme.Equals("npipe", StringComparison.OrdinalIgnoreCase))
        {
            return IPAddress.Loopback.ToString();
        }

        return ResolveLoopbackAddress(dockerEndpoint.Host);
    }

    internal static void BindUnsetHostIpsToLoopback(CreateContainerParameters parameters, string loopbackHostIp)
    {
        if (parameters.HostConfig?.PortBindings is not { } portBindings)
        {
            return;
        }

        foreach (PortBinding binding in portBindings.Values
            .Where(static bindings => bindings is not null)
            .SelectMany(static bindings => bindings))
        {
            if (string.IsNullOrEmpty(binding.HostIP))
            {
                binding.HostIP = loopbackHostIp;
            }
        }
    }

    internal static async Task<bool> IsReadyAsync(HttpResponseMessage response)
    {
        if (response.StatusCode != HttpStatusCode.OK)
        {
            return false;
        }

        try
        {
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync().ConfigureAwait(false));
            return json.RootElement.ValueKind == JsonValueKind.Object &&
                json.RootElement.TryGetProperty("ready", out JsonElement ready) &&
                ready.ValueKind == JsonValueKind.True;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private ServiceBusLiteBuilder WithConfigBytes(byte[] bytes) =>
        Merge(DockerResourceConfiguration, new ServiceBusLiteConfiguration(bytes))
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", ContainerConfigPath);

    private static DockerImage CreateImage(string image)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(image);
        return new DockerImage(image);
    }

    private static string? ResolveLoopbackAddress(string host)
    {
        string unbracketed = host.StartsWith('[') && host.EndsWith(']') ? host[1..^1] : host;
        if (unbracketed.Equals("localhost", StringComparison.OrdinalIgnoreCase))
        {
            return IPAddress.Loopback.ToString();
        }

        if (!IPAddress.TryParse(unbracketed, out IPAddress? address) || !IPAddress.IsLoopback(address))
        {
            return null;
        }

        return address.AddressFamily == AddressFamily.InterNetworkV6
            ? IPAddress.IPv6Loopback.ToString()
            : IPAddress.Loopback.ToString();
    }
}
