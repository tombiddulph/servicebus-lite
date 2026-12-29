using System.Net;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Xml.Linq;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Images;
using Xunit;

namespace ServiceBusLite.Testcontainers.Tests;

public sealed class BuilderTests
{
    private const string InertDockerEndpoint = "tcp://127.0.0.1:2375";

    private static ServiceBusLiteContainer BuildWithoutDocker(ServiceBusLiteBuilder builder) =>
        builder.WithDockerEndpoint(InertDockerEndpoint).Build();

    private static string FindDirectoryBuildProps([CallerFilePath] string sourceFilePath = "")
    {
        foreach (string? start in new[] { AppContext.BaseDirectory, Path.GetDirectoryName(sourceFilePath) })
        {
            if (string.IsNullOrEmpty(start))
            {
                continue;
            }

            var directory = new DirectoryInfo(start);
            while (directory is not null)
            {
                string candidate = Path.Combine(directory.FullName, "Directory.Build.props");
                if (File.Exists(candidate))
                {
                    return candidate;
                }

                directory = directory.Parent;
            }
        }

        throw new FileNotFoundException("Directory.Build.props could not be located from base or source directory.");
    }

    [Fact]
    public void Defaults_match_release_version_bind_dynamic_ports_and_wait_for_health()
    {
        var version = XDocument.Load(FindDirectoryBuildProps())
            .Descendants("Version")
            .First()
            .Value;

        var container = BuildWithoutDocker(new ServiceBusLiteBuilder());
        var config = container.Configuration;

        Assert.Equal(ServiceBusLiteBuilder.DefaultImageTag, version);
        Assert.Equal(ServiceBusLiteBuilder.DefaultImage, config.Image.FullName);
        Assert.True(config.ImagePullPolicy(null!));
        Assert.Equal("true", config.Environments["SERVICEBUSLITE_CONTAINER_BIND"]);
        Assert.Equal(string.Empty, config.PortBindings["5672"]);
        Assert.Equal(string.Empty, config.PortBindings["5300"]);
        Assert.DoesNotContain("SERVICEBUSLITE_CONFIG_PATH", config.Environments.Keys);
        Assert.Empty(config.ResourceMappings);

        var httpStrategy = config.WaitStrategies
            .SelectMany(static strategy => strategy.GetType()
                .GetFields(BindingFlags.Instance | BindingFlags.NonPublic)
                .Select(field => field.GetValue(strategy)))
            .OfType<HttpWaitStrategy>()
            .Single();
        var headers = typeof(HttpWaitStrategy)
            .GetFields(BindingFlags.Instance | BindingFlags.NonPublic)
            .Select(field => field.GetValue(httpStrategy))
            .OfType<IDictionary<string, string>>()
            .FirstOrDefault(static map => map.ContainsKey("Host"));
        Assert.NotNull(headers);
        Assert.Equal("localhost", headers["Host"]);
    }

    [Fact]
    public async Task Configuration_inputs_are_validated_and_mapped_with_expected_target_mode_and_bytes()
    {
        var builder = new ServiceBusLiteBuilder();
        Assert.Throws<ArgumentNullException>(() => builder.WithConfigFile(null!));
        Assert.Throws<ArgumentException>(() => builder.WithConfigFile(" "));
        Assert.Throws<FileNotFoundException>(() => builder.WithConfigFile(Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString())));
        Assert.Throws<ArgumentNullException>(() => builder.WithConfigJson(null!));
        Assert.Throws<ArgumentException>(() => builder.WithConfigJson(" "));

        var emptyPath = Path.GetTempFileName();
        var validPath = Path.GetTempFileName();
        try
        {
            await File.WriteAllTextAsync(emptyPath, "   ");
            Assert.Throws<ArgumentException>(() => builder.WithConfigFile(emptyPath));

            const string payload = """{"UserConfig":{"Namespaces":[{"Name":"sbemulatorns"}]}}""";
            await File.WriteAllTextAsync(validPath, payload, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));

            foreach (ServiceBusLiteBuilder configured in new[] { builder.WithConfigFile(validPath), builder.WithConfigJson(payload) })
            {
                var config = BuildWithoutDocker(configured).Configuration;
                Assert.Equal(ServiceBusLiteBuilder.ContainerConfigPath, config.Environments["SERVICEBUSLITE_CONFIG_PATH"]);

                var mapping = Assert.Single(config.ResourceMappings);
                Assert.Equal(ServiceBusLiteBuilder.ContainerConfigPath, mapping.Target);
                Assert.Equal(UnixFileModes.UserRead | UnixFileModes.GroupRead | UnixFileModes.OtherRead, mapping.FileMode);
                Assert.Equal(payload, Encoding.UTF8.GetString(await mapping.GetAllBytesAsync()));
            }
        }
        finally
        {
            File.Delete(emptyPath);
            File.Delete(validPath);
        }
    }

    [Fact]
    public async Task Repeated_configuration_calls_replace_deterministically_with_single_mapping()
    {
        var filePath = Path.GetTempFileName();
        try
        {
            const string fileJson = """{"source":"file"}""";
            const string inlineJson = """{"source":"inline"}""";
            await File.WriteAllTextAsync(filePath, fileJson, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));

            var fileThenInline = BuildWithoutDocker(new ServiceBusLiteBuilder()
                .WithConfigFile(filePath)
                .WithConfigJson(inlineJson))
                .Configuration;
            var fileThenInlineMapping = Assert.Single(fileThenInline.ResourceMappings);
            Assert.Equal(ServiceBusLiteBuilder.ContainerConfigPath, fileThenInlineMapping.Target);
            Assert.Equal(inlineJson, Encoding.UTF8.GetString(await fileThenInlineMapping.GetAllBytesAsync()));

            var inlineThenFile = BuildWithoutDocker(new ServiceBusLiteBuilder()
                .WithConfigJson(inlineJson)
                .WithConfigFile(filePath))
                .Configuration;
            var inlineThenFileMapping = Assert.Single(inlineThenFile.ResourceMappings);
            Assert.Equal(ServiceBusLiteBuilder.ContainerConfigPath, inlineThenFileMapping.Target);
            Assert.Equal(fileJson, Encoding.UTF8.GetString(await inlineThenFileMapping.GetAllBytesAsync()));
        }
        finally
        {
            File.Delete(filePath);
        }
    }

    [Fact]
    public async Task Builder_cloning_is_immutable_and_preserves_defaults_and_config()
    {
        var original = new ServiceBusLiteBuilder();
        var derived = original
            .WithEnvironment("CUSTOM_BEFORE", "1")
            .WithConfigJson("""{"queue":"a"}""")
            .WithEnvironment("CUSTOM_AFTER", "2")
            .WithLocalImage("dev");

        var originalConfig = BuildWithoutDocker(original).Configuration;
        Assert.Equal(ServiceBusLiteBuilder.DefaultImage, originalConfig.Image.FullName);
        Assert.DoesNotContain("CUSTOM_BEFORE", originalConfig.Environments.Keys);
        Assert.Empty(originalConfig.ResourceMappings);

        var derivedConfig = BuildWithoutDocker(derived).Configuration;
        Assert.Equal("servicebus-lite:dev", derivedConfig.Image.FullName);
        Assert.False(derivedConfig.ImagePullPolicy(null!));
        Assert.Equal("true", derivedConfig.Environments["SERVICEBUSLITE_CONTAINER_BIND"]);
        Assert.Equal("1", derivedConfig.Environments["CUSTOM_BEFORE"]);
        Assert.Equal("2", derivedConfig.Environments["CUSTOM_AFTER"]);
        Assert.Equal(string.Empty, derivedConfig.PortBindings["5672"]);
        Assert.Equal(string.Empty, derivedConfig.PortBindings["5300"]);
        var mapping = Assert.Single(derivedConfig.ResourceMappings);
        Assert.Equal("""{"queue":"a"}""", Encoding.UTF8.GetString(await mapping.GetAllBytesAsync()));
    }

    [Fact]
    public void Images_and_pull_policies_are_validated_and_configured()
    {
        Assert.Throws<ArgumentNullException>(() => new ServiceBusLiteBuilder((IImage)null!));
        Assert.Throws<ArgumentNullException>(() => new ServiceBusLiteBuilder((string)null!));
        Assert.Throws<ArgumentException>(() => new ServiceBusLiteBuilder(" "));
        Assert.Throws<ArgumentNullException>(() => new ServiceBusLiteBuilder().WithLocalImage(null!));
        Assert.Throws<ArgumentException>(() => new ServiceBusLiteBuilder().WithLocalImage(" "));

        var fromString = BuildWithoutDocker(new ServiceBusLiteBuilder("example/image:tag")).Configuration;
        Assert.Equal("example/image:tag", fromString.Image.FullName);
        Assert.True(fromString.ImagePullPolicy(null!));

        var fromImage = BuildWithoutDocker(new ServiceBusLiteBuilder(new DockerImage("example/custom:1"))).Configuration;
        Assert.Equal("example/custom:1", fromImage.Image.FullName);
        Assert.True(fromImage.ImagePullPolicy(null!));

        var defaultLocal = BuildWithoutDocker(new ServiceBusLiteBuilder().WithLocalImage()).Configuration;
        Assert.Equal("servicebus-lite:local", defaultLocal.Image.FullName);
        Assert.False(defaultLocal.ImagePullPolicy(null!));

        var customLocal = BuildWithoutDocker(new ServiceBusLiteBuilder().WithLocalImage("custom")).Configuration;
        Assert.Equal("servicebus-lite:custom", customLocal.Image.FullName);
        Assert.False(customLocal.ImagePullPolicy(null!));
    }

    [Fact]
    public void Container_getters_throw_before_start()
    {
        var container = BuildWithoutDocker(new ServiceBusLiteBuilder());
        Assert.Throws<InvalidOperationException>(() => container.GetAmqpPort());
        Assert.Throws<InvalidOperationException>(() => container.GetAdministrationPort());
        Assert.Throws<InvalidOperationException>(() => container.GetConnectionString());
        Assert.Throws<InvalidOperationException>(() => container.GetAdministrationConnectionString());
    }

    [Theory]
    [InlineData(null, null, false, "127.0.0.1")]
    [InlineData("unix:///var/run/docker.sock", null, false, "127.0.0.1")]
    [InlineData("npipe://./pipe/docker_engine", null, false, "127.0.0.1")]
    [InlineData("tcp://127.0.0.1:2375", null, false, "127.0.0.1")]
    [InlineData("tcp://localhost:2375", " ", false, "127.0.0.1")]
    [InlineData("tcp://docker:2375", " LOCALHOST ", false, "127.0.0.1")]
    [InlineData("tcp://localhost:2375", "127.0.0.1", false, "127.0.0.1")]
    [InlineData("tcp://[::1]:2375", null, false, "::1")]
    [InlineData("unix:///var/run/docker.sock", "::1", false, "::1")]
    [InlineData("unix:///var/run/docker.sock", "[::1]", false, "::1")]
    [InlineData("tcp://docker:2375", null, false, null)]
    [InlineData("tcp://192.0.2.1:2376", null, false, null)]
    [InlineData("unix:///var/run/docker.sock", "host.docker.internal", false, null)]
    [InlineData("tcp://localhost:2375", "192.0.2.1", false, null)]
    [InlineData("unix:///var/run/docker.sock", null, true, null)]
    [InlineData("tcp://localhost:2375", "127.0.0.1", true, null)]
    [InlineData("npipe://./pipe/docker_engine", "[::1]", true, null)]
    public void Host_binding_policy_applies_to_both_ports_and_preserves_explicit_addresses(
        string? endpoint,
        string? hostOverride,
        bool runningInContainer,
        string? expected)
    {
        var address = ServiceBusLiteBuilder.ResolveLoopbackHostIp(
            endpoint is null ? null : new Uri(endpoint),
            hostOverride,
            runningInContainer);
        Assert.Equal(expected, address);

        var parameters = new CreateContainerParameters
        {
            HostConfig = new HostConfig
            {
                PortBindings = new Dictionary<string, IList<PortBinding>>
                {
                    ["5672/tcp"] =
                    [
                        new PortBinding { HostIP = null!, HostPort = string.Empty },
                        new PortBinding { HostIP = "127.0.0.2" },
                    ],
                    ["5300/tcp"] =
                    [
                        new PortBinding { HostIP = "", HostPort = string.Empty },
                        new PortBinding { HostIP = "0.0.0.0" },
                    ],
                    ["5301/tcp"] = null!,
                },
            },
        };

        if (address is not null)
        {
            ServiceBusLiteBuilder.BindUnsetHostIpsToLoopback(parameters, address);
        }

        var bindings = parameters.HostConfig.PortBindings;
        Assert.Equal(expected, bindings["5672/tcp"][0].HostIP);
        Assert.Equal(expected ?? "", bindings["5300/tcp"][0].HostIP);
        Assert.Equal("127.0.0.2", bindings["5672/tcp"][1].HostIP);
        Assert.Equal("0.0.0.0", bindings["5300/tcp"][1].HostIP);
        Assert.Equal(string.Empty, bindings["5672/tcp"][0].HostPort);
        Assert.Equal(string.Empty, bindings["5300/tcp"][0].HostPort);
    }

    [Theory]
    [InlineData(HttpStatusCode.OK, "{\"ready\":true}", true)]
    [InlineData(HttpStatusCode.OK, "{\"ready\":false}", false)]
    [InlineData(HttpStatusCode.OK, "not json", false)]
    [InlineData(HttpStatusCode.ServiceUnavailable, "{\"ready\":true}", false)]
    public async Task Readiness_requires_successful_ready_response(HttpStatusCode status, string body, bool expected)
    {
        using var response = new HttpResponseMessage(status) { Content = new StringContent(body) };
        Assert.Equal(expected, await ServiceBusLiteBuilder.IsReadyAsync(response));
    }

    [Theory]
    [InlineData("localhost", "localhost")]
    [InlineData("127.0.0.1", "127.0.0.1")]
    [InlineData("::1", "[::1]")]
    [InlineData("[::1]", "[::1]")]
    public void Connection_strings_format_host(string host, string expected)
    {
        var result = ServiceBusLiteContainer.CreateConnectionString(host, 1234);
        Assert.Equal(
            $"Endpoint=sb://{expected}:1234;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            result);
    }
}
