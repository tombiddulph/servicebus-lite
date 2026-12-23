using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Runtime.Versioning;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;

namespace ServiceBusLite.Testcontainers;

public sealed class ServiceBusLiteFixtureTests
{
    private static string ConfigPath => Path.Combine(AppContext.BaseDirectory, "Config.json");

    [Fact]
    public async Task Starts_with_image_override_dynamic_loopback_ports_readiness_and_separate_connection_strings()
    {
        var image = new ServiceBusLiteFixtureOptions().Image;
        await using var fixture = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { Image = image });

        await fixture.InitializeAsync();

        Assert.Equal(image, fixture.Image);
        Assert.True(fixture.AmqpPort > 0);
        Assert.True(fixture.AdministrationPort > 0);
        Assert.NotEqual(5672, fixture.AmqpPort);
        Assert.NotEqual(5300, fixture.AdministrationPort);
        Assert.NotEqual(fixture.AmqpPort, fixture.AdministrationPort);
        Assert.Equal($"endpoint=sb://127.0.0.1:{fixture.AmqpPort};", Prefix(fixture.MessagingConnectionString));
        Assert.Equal($"endpoint=sb://127.0.0.1:{fixture.AdministrationPort};", Prefix(fixture.AdministrationConnectionString));
        Assert.NotEqual(fixture.MessagingConnectionString, fixture.AdministrationConnectionString);
        Assert.NotEqual(Prefix(fixture.MessagingConnectionString), Prefix(fixture.AdministrationConnectionString));

        var inspect = DockerCli.InspectContainer(fixture.ContainerName);
        Assert.Equal("running", inspect.GetProperty("State").GetProperty("Status").GetString());
        Assert.Equal(image, inspect.GetProperty("Config").GetProperty("Image").GetString());

        var environment = Environment(inspect);
        Assert.Contains("SERVICEBUSLITE_CONTAINER_BIND=true", environment);
        Assert.Contains("SERVICEBUSLITE_UI_ENABLED=false", environment);
        Assert.DoesNotContain(environment, value => value.StartsWith("SERVICEBUSLITE_CONFIG_PATH=", StringComparison.Ordinal));
        Assert.DoesNotContain(environment, value => value.StartsWith("SERVICEBUSLITE_METADATA_PATH=", StringComparison.Ordinal));
        Assert.Empty(inspect.GetProperty("Mounts").EnumerateArray());

        var configuredBindings = inspect.GetProperty("HostConfig").GetProperty("PortBindings");
        Assert.Equal("127.0.0.1", Assert.Single(configuredBindings.GetProperty("5672/tcp").EnumerateArray())
            .GetProperty("HostIp").GetString());
        Assert.Equal("127.0.0.1", Assert.Single(configuredBindings.GetProperty("5300/tcp").EnumerateArray())
            .GetProperty("HostIp").GetString());
        var bindings = inspect.GetProperty("NetworkSettings").GetProperty("Ports");
        AssertLoopbackBinding(bindings, "5672/tcp", fixture.AmqpPort);
        AssertLoopbackBinding(bindings, "5300/tcp", fixture.AdministrationPort);

        using var http = fixture.CreateHttpClient();
        using var health = await http.GetAsync("health");
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
        Assert.Equal("""{"ready":true}""", (await health.Content.ReadAsStringAsync()).Trim());

        var administration = fixture.CreateAdministrationClient();
        var orders = (await administration.GetQueueAsync("orders")).Value;
        Assert.Equal("orders", orders.Name);

        await using var client = fixture.CreateMessagingClient();
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("fixture-ready") { MessageId = "ready" });
        await using var receiver = client.CreateReceiver("orders");
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        Assert.Equal("fixture-ready", message.Body.ToString());
        await receiver.CompleteMessageAsync(message);
    }

    [Fact]
    public async Task Mounts_optional_config_read_only_and_applies_it()
    {
        await using var fixture = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { ConfigPath = ConfigPath });

        await fixture.StartAsync();

        var administration = fixture.CreateAdministrationClient();
        var orders = (await administration.GetQueueAsync("orders")).Value;
        Assert.Equal(3, orders.MaxDeliveryCount);
        var topic = (await administration.GetTopicAsync("events")).Value;
        Assert.Equal("events", topic.Name);

        var inspect = DockerCli.InspectContainer(fixture.ContainerName);
        Assert.Contains("SERVICEBUSLITE_CONFIG_PATH=/app/Config.json", Environment(inspect));
        var mount = Assert.Single(inspect.GetProperty("Mounts").EnumerateArray());
        Assert.Equal("bind", mount.GetProperty("Type").GetString());
        Assert.Equal(ConfigPath, mount.GetProperty("Source").GetString());
        Assert.Equal("/app/Config.json", mount.GetProperty("Destination").GetString());
        Assert.False(mount.GetProperty("RW").GetBoolean());
        DockerCli.Run("exec", fixture.ContainerName, "sh", "-ec", "test -r /app/Config.json && test ! -w /app/Config.json");
    }

    [Fact]
    public async Task Concurrent_fixtures_with_identical_entity_names_isolate_messages_schedules_and_dead_letters()
    {
        await using var first = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { ConfigPath = ConfigPath });
        await using var second = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { ConfigPath = ConfigPath });

        await Task.WhenAll(first.StartAsync(), second.StartAsync());

        Assert.NotEqual(first.ContainerName, second.ContainerName);
        Assert.NotEqual(first.NetworkName, second.NetworkName);
        Assert.NotEqual(first.AmqpPort, second.AmqpPort);
        Assert.NotEqual(first.AdministrationPort, second.AdministrationPort);
        Assert.DoesNotContain(Environment(DockerCli.InspectContainer(first.ContainerName)),
            value => value.StartsWith("SERVICEBUSLITE_METADATA_PATH=", StringComparison.Ordinal));
        Assert.DoesNotContain(Environment(DockerCli.InspectContainer(second.ContainerName)),
            value => value.StartsWith("SERVICEBUSLITE_METADATA_PATH=", StringComparison.Ordinal));

        await using var firstClient = first.CreateMessagingClient();
        await using var secondClient = second.CreateMessagingClient();
        await using var firstReceiver = firstClient.CreateReceiver("orders");
        await using var secondReceiver = secondClient.CreateReceiver("orders");
        await using var firstSender = firstClient.CreateSender("orders");
        await using var secondSender = secondClient.CreateSender("orders");

        await firstSender.SendMessageAsync(new ServiceBusMessage("only-first") { MessageId = "identical-id" });
        Assert.Null(await secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));

        await secondSender.SendMessageAsync(new ServiceBusMessage("only-second") { MessageId = "identical-id" });
        var secondMessage = await secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var firstMessage = await firstReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(firstMessage);
        Assert.NotNull(secondMessage);
        Assert.Equal("only-first", firstMessage.Body.ToString());
        Assert.Equal("only-second", secondMessage.Body.ToString());
        Assert.Equal("identical-id", firstMessage.MessageId);
        Assert.Equal("identical-id", secondMessage.MessageId);
        await firstReceiver.CompleteMessageAsync(firstMessage);
        await secondReceiver.CompleteMessageAsync(secondMessage);
        Assert.Null(await firstReceiver.PeekMessageAsync());
        Assert.Null(await secondReceiver.PeekMessageAsync());

        var due = DateTimeOffset.UtcNow.AddSeconds(3);
        await firstSender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled-first") { MessageId = "scheduled-identical" }, due);
        await secondSender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled-second") { MessageId = "scheduled-identical" }, due);

        var scheduledFirst = await firstReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        var scheduledSecond = await secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(scheduledFirst);
        Assert.NotNull(scheduledSecond);
        Assert.Equal("scheduled-first", scheduledFirst.Body.ToString());
        Assert.Equal("scheduled-second", scheduledSecond.Body.ToString());
        Assert.Equal("scheduled-identical", scheduledFirst.MessageId);
        Assert.Equal("scheduled-identical", scheduledSecond.MessageId);
        await firstReceiver.CompleteMessageAsync(scheduledFirst);
        await secondReceiver.CompleteMessageAsync(scheduledSecond);
        Assert.Null(await firstReceiver.PeekMessageAsync());
        Assert.Null(await secondReceiver.PeekMessageAsync());

        async Task DeadLetterAsync(ServiceBusClient client, string body)
        {
            await using var sender = client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = "dead-identical" });
            await using var receiver = client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            Assert.Equal(body, message.Body.ToString());
            await receiver.DeadLetterMessageAsync(message, "fixture-isolation", "same-reason");
        }

        await Task.WhenAll(DeadLetterAsync(firstClient, "dead-first"), DeadLetterAsync(secondClient, "dead-second"));

        await using var firstDeadLetters = firstClient.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });
        await using var secondDeadLetters = secondClient.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });
        var firstDead = await firstDeadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var secondDead = await secondDeadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(firstDead);
        Assert.NotNull(secondDead);
        Assert.Equal("dead-first", firstDead.Body.ToString());
        Assert.Equal("dead-second", secondDead.Body.ToString());
        Assert.Equal("dead-identical", firstDead.MessageId);
        Assert.Equal("dead-identical", secondDead.MessageId);
        Assert.Equal("fixture-isolation", firstDead.DeadLetterReason);
        Assert.Equal("fixture-isolation", secondDead.DeadLetterReason);
        await firstDeadLetters.CompleteMessageAsync(firstDead);
        await secondDeadLetters.CompleteMessageAsync(secondDead);
        Assert.Null(await firstDeadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
        Assert.Null(await secondDeadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task Disposal_removes_only_owned_resources_and_leaves_foreign_resources()
    {
        var id = Guid.NewGuid().ToString("N")[..12];
        var foreignContainer = $"sbl-foreign-container-{id}";
        var foreignVolume = $"sbl-foreign-volume-{id}";
        var foreignNetwork = $"sbl-foreign-network-{id}";
        await using var fixture = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions
        {
            Storage = ServiceBusLiteStorage.Sqlite
        });
        Assert.NotNull(fixture.VolumeName);
        var ownedVolume = fixture.VolumeName!;

        try
        {
            DockerCli.Run("volume", "create", foreignVolume);
            DockerCli.Run("network", "create", foreignNetwork);
            DockerCli.Run("create", "--name", foreignContainer, "--network", foreignNetwork,
                "--volume", $"{foreignVolume}:/data", fixture.Image);

            await fixture.StartAsync();

            Assert.True(DockerCli.ContainerExists(fixture.ContainerName));
            Assert.True(DockerCli.NetworkExists(fixture.NetworkName));
            Assert.True(DockerCli.VolumeExists(ownedVolume));
            DockerCli.Run("exec", fixture.ContainerName, "test", "-s", "/data/broker.db");

            var inspect = DockerCli.InspectContainer(fixture.ContainerName);
            Assert.Contains("SERVICEBUSLITE_METADATA_PATH=/data/broker.db", Environment(inspect));
            var mounts = inspect.GetProperty("Mounts").EnumerateArray().ToArray();
            Assert.Contains(mounts, mount =>
                mount.GetProperty("Destination").GetString() == "/data" &&
                mount.GetProperty("Name").GetString() == ownedVolume);

            await fixture.DisposeAsync();
            await fixture.DisposeAsync();

            Assert.False(DockerCli.ContainerExists(fixture.ContainerName));
            Assert.False(DockerCli.NetworkExists(fixture.NetworkName));
            Assert.False(DockerCli.VolumeExists(ownedVolume));
            Assert.True(DockerCli.ContainerExists(foreignContainer));
            Assert.True(DockerCli.NetworkExists(foreignNetwork));
            Assert.True(DockerCli.VolumeExists(foreignVolume));
        }
        finally
        {
            await fixture.DisposeAsync();
            DockerCli.Try("rm", "-f", foreignContainer);
            DockerCli.Try("volume", "rm", foreignVolume);
            DockerCli.Try("network", "rm", foreignNetwork);
        }
    }

    [Fact]
    public async Task Startup_failure_cleans_up_owned_resources_and_missing_config_fails_before_docker()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-invalid-config-");
        try
        {
            var invalidConfig = Path.Combine(directory.FullName, "Config.json");
            await File.WriteAllTextAsync(invalidConfig, "{");
            await using var fixture = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions
            {
                ConfigPath = invalidConfig,
                StartupTimeout = TimeSpan.FromSeconds(3)
            });

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.StartAsync());
            Assert.IsType<DotNet.Testcontainers.Containers.ContainerNotRunningException>(exception.InnerException);
            Assert.False(DockerCli.ContainerExists(fixture.ContainerName));
            Assert.False(DockerCli.NetworkExists(fixture.NetworkName));
            Assert.Null(fixture.VolumeName);
            await fixture.DisposeAsync();

            await using var missing = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions
            {
                ConfigPath = Path.Combine(directory.FullName, "missing.json")
            });
            await Assert.ThrowsAsync<FileNotFoundException>(() => missing.StartAsync());
            Assert.False(DockerCli.ContainerExists(missing.ContainerName));
            Assert.False(DockerCli.NetworkExists(missing.NetworkName));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Cancellation_during_startup_cleans_up_owned_resources()
    {
        await using (var preCancelled = new ServiceBusLiteFixture())
        {
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => preCancelled.StartAsync(canceled.Token));
            Assert.False(DockerCli.ContainerExists(preCancelled.ContainerName));
            Assert.False(DockerCli.NetworkExists(preCancelled.NetworkName));
        }

        if (!OperatingSystem.IsLinux())
        {
            return;
        }

        var directory = Directory.CreateTempSubdirectory("sbl-fifo-config-");
        var fifo = Path.Combine(directory.FullName, "Config.json");
        MkFifo(fifo);
        await using var fixture = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions
        {
            ConfigPath = fifo,
            StartupTimeout = TimeSpan.FromSeconds(30)
        });
        using var cancellation = new CancellationTokenSource();
        var start = fixture.StartAsync(cancellation.Token);
        try
        {
            await DockerCli.WaitForRunningAsync(fixture.ContainerName, TimeSpan.FromSeconds(10));
            await Task.Delay(300);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => start);
            Assert.False(DockerCli.ContainerExists(fixture.ContainerName));
            Assert.False(DockerCli.NetworkExists(fixture.NetworkName));
        }
        finally
        {
            cancellation.Cancel();
            await fixture.DisposeAsync();
            try
            {
                await start;
            }
            catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException)
            {
            }
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Disposed_default_memory_fixture_can_be_replaced_with_a_clean_second_run()
    {
        await using var first = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { ConfigPath = ConfigPath });
        await first.StartAsync();
        await using (var client = first.CreateMessagingClient())
        {
            await using var sender = client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("old-active") { MessageId = "old-active" });
            await sender.ScheduleMessageAsync(
                new ServiceBusMessage("old-scheduled") { MessageId = "old-scheduled" },
                DateTimeOffset.UtcNow.AddHours(1));
            await using var receiver = client.CreateReceiver("orders");
            var toDeadLetter = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(toDeadLetter);
            Assert.Equal("old-active", toDeadLetter.Body.ToString());
            await receiver.DeadLetterMessageAsync(toDeadLetter, "old-dead-letter", "old-reason");
            await sender.SendMessageAsync(new ServiceBusMessage("old-active") { MessageId = "old-active-2" });
        }

        var firstAmqpPort = first.AmqpPort;
        var firstAdministrationPort = first.AdministrationPort;
        await first.DisposeAsync();
        Assert.False(DockerCli.ContainerExists(first.ContainerName));
        Assert.False(DockerCli.NetworkExists(first.NetworkName));

        await using var second = new ServiceBusLiteFixture(new ServiceBusLiteFixtureOptions { ConfigPath = ConfigPath });
        await second.StartAsync();
        Assert.NotEqual(first.ContainerName, second.ContainerName);
        Assert.NotEqual(first.NetworkName, second.NetworkName);
        Assert.NotEqual(firstAmqpPort, second.AmqpPort);
        Assert.NotEqual(firstAdministrationPort, second.AdministrationPort);

        await using var secondClient = second.CreateMessagingClient();
        await using var secondReceiver = secondClient.CreateReceiver("orders");
        Assert.Null(await secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
        Assert.Null(await secondReceiver.PeekMessageAsync());
        await using var secondDeadLetters = secondClient.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });
        Assert.Null(await secondDeadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
        var properties = (await second.CreateAdministrationClient().GetQueueRuntimePropertiesAsync("orders")).Value;
        Assert.Equal(0, properties.ActiveMessageCount);
        Assert.Equal(0, properties.ScheduledMessageCount);
        Assert.Equal(0, properties.DeadLetterMessageCount);
    }

    private static string Prefix(string connectionString)
    {
        var index = connectionString.IndexOf(';');
        return (index < 0 ? connectionString : connectionString[..(index + 1)]).ToLowerInvariant();
    }

    private static string[] Environment(JsonElement inspect) =>
        [.. inspect.GetProperty("Config").GetProperty("Env").EnumerateArray().Select(value => value.GetString() ?? "")];

    private static void AssertLoopbackBinding(JsonElement bindings, string portKey, int expectedPort)
    {
        var binding = Assert.Single(bindings.GetProperty(portKey).EnumerateArray());
        Assert.Equal("127.0.0.1", binding.GetProperty("HostIp").GetString());
        Assert.Equal(expectedPort.ToString(CultureInfo.InvariantCulture), binding.GetProperty("HostPort").GetString());
    }

    [SupportedOSPlatform("linux")]
    private static void MkFifo(string path)
    {
        using var process = new Process
        {
            StartInfo = new ProcessStartInfo("mkfifo")
            {
                RedirectStandardError = true,
                UseShellExecute = false
            }
        };
        process.StartInfo.ArgumentList.Add(path);
        process.Start();
        var error = process.StandardError.ReadToEnd();
        process.WaitForExit();
        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException($"mkfifo failed: {error}");
        }

        File.SetUnixFileMode(path,
            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
    }
}

internal static class DockerCli
{
    public static string Run(params string[] arguments)
    {
        var result = Execute(arguments);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"docker {arguments[0]} failed ({result.ExitCode}): {result.Stdout}{result.Stderr}".Trim());
        }

        return result.Stdout.Trim();
    }

    public static bool Try(params string[] arguments) => Execute(arguments).ExitCode == 0;

    public static bool ContainerExists(string name) => Try("container", "inspect", name);
    public static bool VolumeExists(string name) => Try("volume", "inspect", name);
    public static bool NetworkExists(string name) => Try("network", "inspect", name);

    public static JsonElement InspectContainer(string name)
    {
        using var document = JsonDocument.Parse(Run("container", "inspect", name));
        return document.RootElement[0].Clone();
    }

    public static async Task WaitForRunningAsync(string name, TimeSpan timeout)
    {
        var stopwatch = Stopwatch.StartNew();
        while (stopwatch.Elapsed < timeout)
        {
            var result = Execute(["container", "inspect", "--format", "{{.State.Running}}", name]);
            if (result.ExitCode == 0 && result.Stdout.Trim() == "true")
            {
                return;
            }

            await Task.Delay(50);
        }
        throw new TimeoutException($"Container '{name}' did not start within {timeout}.");
    }

    private static (int ExitCode, string Stdout, string Stderr) Execute(string[] arguments)
    {
        using var process = new Process
        {
            StartInfo = new ProcessStartInfo("docker")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false
            }
        };
        foreach (var argument in arguments)
        {
            process.StartInfo.ArgumentList.Add(argument);
        }

        process.Start();
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        if (!process.WaitForExit(30_000))
        {
            process.Kill(entireProcessTree: true);
            throw new TimeoutException($"docker {arguments[0]} timed out.");
        }
        return (process.ExitCode, stdout.GetAwaiter().GetResult(), stderr.GetAwaiter().GetResult());
    }
}
