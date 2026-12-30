using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class StandaloneManualClockConformanceTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Killed_broker_restarts_on_same_ports_with_expected_storage_state(bool durable)
    {
        for (int outerAttempt = 0; ; outerAttempt++)
        {
            var directory = Directory.CreateTempSubdirectory("sbl-kill-recovery-");
            var instance = "lc" + Guid.NewGuid().ToString("N")[..12];
            var (amqpPort, adminPort) = FreePortPair();
            var connection =
                $"Endpoint=sb://127.0.0.1:{amqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
            Process StartBroker()
            {
                var start = new ProcessStartInfo("dotnet")
                {
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true,
                };
                foreach (
                    var key in start
                        .Environment.Keys.Where(key =>
                            key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)
                        )
                        .ToArray()
                )
                {
                    start.Environment.Remove(key);
                }
                start.ArgumentList.Add(typeof(ServiceBusLite.Native.Program).Assembly.Location);
                start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                );
                start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                );
                start.Environment.Remove("SERVICEBUSLITE_METADATA_PATH");
                start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = "true";
                start.Environment[LocalManagementChannel.InstanceEnvironmentVariable] = instance;
                if (durable)
                {
                    start.Environment["SERVICEBUSLITE_METADATA_PATH"] = Path.Combine(
                        directory.FullName,
                        "broker.db"
                    );
                }
                return Process.Start(start)!;
            }

            async Task StopAsync(Process process)
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
            }

            try
            {
                using (var first = StartBroker())
                {
                    try
                    {
                        await WaitForReadyLineAsync(first, TimeSpan.FromSeconds(20));
                        if (durable)
                        {
                            var collision = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                                ServiceBusLite.Testing.ServiceBusLiteHost.StartAsync(o =>
                                    o.DatabasePath = Path.Combine(directory.FullName, "broker.db")
                                )
                            );
                            Assert.Contains(
                                "exclusive storage access",
                                collision.Message,
                                StringComparison.Ordinal
                            );
                        }
                        await using (
                            var management = await LocalManagementClient.ConnectAsync(
                                new LocalManagementClientOptions
                                {
                                    Instance = instance,
                                    ConnectTimeout = TimeSpan.FromSeconds(5),
                                    RequestTimeout = TimeSpan.FromSeconds(5),
                                }
                            )
                        )
                        {
                            Assert.True(
                                (
                                    await management
                                        .GetBrokerAsync(default)
                                        .WaitAsync(TimeSpan.FromSeconds(10))
                                ).Ready
                            );
                        }
                        await using var client = new ServiceBusClient(connection);
                        await using var sender = client.CreateSender("orders");
                        await sender
                            .SendMessageAsync(new ServiceBusMessage("survivor"))
                            .WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    finally
                    {
                        await StopAsync(first);
                    }
                }

                // Restart on the exact same ports. Allow a brief retry if the kernel is still
                // releasing the killed process's listening socket before falling back to a fresh
                // attempt on an external ephemeral port steal.
                Process? second = null;
                for (int restartAttempt = 0; ; restartAttempt++)
                {
                    second = StartBroker();
                    try
                    {
                        await WaitForReadyLineAsync(second, TimeSpan.FromSeconds(20));
                        break;
                    }
                    catch (StartupBindException) when (restartAttempt < 2)
                    {
                        await StopAsync(second);
                        second.Dispose();
                        second = null;
                        await Task.Delay(150);
                    }
                    catch
                    {
                        await StopAsync(second);
                        second.Dispose();
                        second = null;
                        throw;
                    }
                }

                using (second)
                {
                    try
                    {
                        await using (
                            var management = await LocalManagementClient.ConnectAsync(
                                new LocalManagementClientOptions
                                {
                                    Instance = instance,
                                    ConnectTimeout = TimeSpan.FromSeconds(5),
                                    RequestTimeout = TimeSpan.FromSeconds(5),
                                }
                            )
                        )
                        {
                            Assert.True(
                                (
                                    await management
                                        .GetBrokerAsync(default)
                                        .WaitAsync(TimeSpan.FromSeconds(10))
                                ).Ready
                            );
                        }
                        await using var client = new ServiceBusClient(connection);
                        await using var receiver = client.CreateReceiver("orders");
                        var message = await receiver
                            .ReceiveMessageAsync(TimeSpan.FromSeconds(2))
                            .WaitAsync(TimeSpan.FromSeconds(10));
                        if (durable)
                        {
                            Assert.NotNull(message);
                            Assert.Equal("survivor", message.Body.ToString());
                            await receiver
                                .CompleteMessageAsync(message)
                                .WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        else
                        {
                            Assert.Null(message);
                        }

                        // SIGTERM follows the normal host shutdown path. The first broker
                        // was killed, so reaching this point also proves stale discovery
                        // state did not prevent reuse of this exact management instance.
                        if (!OperatingSystem.IsWindows())
                        {
                            var signal = new ProcessStartInfo("kill") { UseShellExecute = false };
                            signal.ArgumentList.Add("-TERM");
                            signal.ArgumentList.Add(
                                second.Id.ToString(System.Globalization.CultureInfo.InvariantCulture)
                            );
                            using var signalProcess = Process.Start(signal)!;
                            await signalProcess.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                            Assert.Equal(0, signalProcess.ExitCode);
                            await second.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                            Assert.Equal(0, second.ExitCode);
                            Assert.False(
                                File.Exists(LocalManagementChannel.GetDescriptorPath(instance))
                            );
                        }
                    }
                    finally
                    {
                        await StopAsync(second);
                    }
                }

                return;
            }
            catch (StartupBindException) when (outerAttempt < 2)
            {
                // Another concurrent test grabbed the ephemeral port during the FreePort/kill gap; retry with fresh ports.
            }
            finally
            {
                // A force-killed process cannot remove its own discovery descriptor.
                // This unique instance belongs only to this test.
                DeleteDescriptorSafely(instance);
                directory.Delete(recursive: true);
            }
        }
    }

    [Fact]
    public async Task Default_standalone_mode_uses_system_clock_and_rejects_advance()
    {
        await using var broker = await StandaloneBrokerFixture.StartAsync(manualClock: false);

        Assert.False(
            broker.Management.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock)
        );
        BrokerSummary summary = await broker.Management.GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.System, summary.ClockMode);
        Assert.NotNull(summary.BrokerUtcNow);
        Assert.Throws<NotSupportedException>(() => broker.Management.GetClock());
        Assert.Throws<NotSupportedException>(() =>
            broker.Management.Advance(TimeSpan.FromMinutes(1))
        );
    }

    [Fact]
    public async Task Standalone_manual_clock_matches_embedded_schedules_locks_expiry_and_duplicates()
    {
        var initialUtc = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        await using var broker = await StandaloneBrokerFixture.StartAsync(
            manualClock: true,
            initialUtc: initialUtc
        );

        Assert.True(
            broker.Management.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock)
        );
        BrokerSummary summary = await broker.Management.GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.Manual, summary.ClockMode);
        Assert.Equal(initialUtc, summary.BrokerUtcNow);

        // Reject negative, zero, and excessive jumps.
        Assert.Throws<ArgumentOutOfRangeException>(() => broker.Management.Advance(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            broker.Management.Advance(TimeSpan.FromSeconds(-1))
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            broker.Management.Advance(TimeSpan.FromDays(366))
        );

        await broker.Administration.CreateQueueAsync(
            new CreateQueueOptions("reminders")
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
                LockDuration = TimeSpan.FromMinutes(1),
                DeadLetteringOnMessageExpiration = true,
            }
        );
        await broker.Administration.CreateTopicAsync("parcels");
        await broker.Administration.CreateSubscriptionAsync("parcels", "notify");

        await using var client = new ServiceBusClient(broker.ConnectionString);
        await using var queueSender = client.CreateSender("reminders");
        await using var queueReceiver = client.CreateReceiver("reminders");
        await using var topicSender = client.CreateSender("parcels");
        await using var subReceiver = client.CreateReceiver("parcels", "notify");

        // 1. Parcel reminder scheduled for tomorrow on both queue and topic stays scheduled until advanced.
        await queueSender.ScheduleMessageAsync(
            new ServiceBusMessage("parcel-reminder"),
            initialUtc.AddDays(1)
        );
        await topicSender.ScheduleMessageAsync(
            new ServiceBusMessage("topic-reminder"),
            initialUtc.AddDays(1)
        );
        var peeked = await queueReceiver.PeekMessageAsync();
        Assert.NotNull(peeked);
        Assert.Equal(ServiceBusMessageState.Scheduled, peeked.State);
        Assert.Null(await subReceiver.PeekMessageAsync());

        // Advance forward by 1 day via the local test control.
        BrokerClockStatus afterDay = broker.Management.Advance(TimeSpan.FromDays(1));
        Assert.Equal(initialUtc.AddDays(1), afterDay.UtcNow);

        var locked = await queueReceiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(locked);
        Assert.Equal("parcel-reminder", locked.Body.ToString());
        Assert.Equal(1, locked.DeliveryCount);

        var topicDelivery = await subReceiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(topicDelivery);
        Assert.Equal("topic-reminder", topicDelivery.Body.ToString());
        await subReceiver.CompleteMessageAsync(topicDelivery);

        // 2. Peek-lock expiry and redelivery on manual advance.
        broker.Management.Advance(TimeSpan.FromSeconds(61));
        var redelivered = await queueReceiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(redelivered);
        Assert.Equal(locked.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await queueReceiver.CompleteMessageAsync(redelivered);

        // 3. TTL expiry to dead-letter queue on manual advance.
        ServiceBusMessage ShortLived() =>
            new("expires") { MessageId = "dup-1", TimeToLive = TimeSpan.FromSeconds(30) };
        await queueSender.SendMessageAsync(ShortLived());
        broker.Management.Advance(TimeSpan.FromMinutes(1));
        await using var deadReceiver = client.CreateReceiver(
            "reminders",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        var expired = await deadReceiver.PeekMessageAsync();
        Assert.NotNull(expired);
        Assert.Equal("dup-1", expired.MessageId);

        // 4. Duplicate detection window uses the manual broker clock.
        await queueSender.SendMessageAsync(ShortLived());
        Assert.Null(await queueReceiver.PeekMessageAsync());
        broker.Management.Advance(TimeSpan.FromMinutes(5));
        await queueSender.SendMessageAsync(ShortLived());
        var accepted = await queueReceiver.PeekMessageAsync();
        Assert.NotNull(accepted);
        Assert.Equal("dup-1", accepted.MessageId);
    }

    [Fact]
    public async Task Transport_and_receive_timeouts_still_use_elapsed_real_time_while_broker_clock_is_frozen()
    {
        var initialUtc = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
        await using var broker = await StandaloneBrokerFixture.StartAsync(
            manualClock: true,
            initialUtc: initialUtc
        );
        await broker.Administration.CreateQueueAsync("parcel-wait");

        await using var client = new ServiceBusClient(broker.ConnectionString);
        await using var sender = client.CreateSender("parcel-wait");
        await using var receiver = client.CreateReceiver("parcel-wait");

        // Schedule a message for tomorrow while broker time is frozen.
        await sender.ScheduleMessageAsync(new ServiceBusMessage("tomorrow"), initialUtc.AddDays(1));

        // AMQP receive timeout must complete in real elapsed time while broker clock stays frozen.
        var sw = Stopwatch.StartNew();
        ServiceBusReceivedMessage? received = await receiver.ReceiveMessageAsync(
            TimeSpan.FromMilliseconds(350)
        );
        sw.Stop();
        Assert.Null(received);
        Assert.InRange(sw.ElapsedMilliseconds, 200, 4000);
        Assert.Equal(initialUtc, broker.Management.GetClock().UtcNow);

        // Local management receive wait timeout must also complete in real elapsed time while broker clock stays frozen.
        EntityPage queues = await broker.Management.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, Search: "parcel-wait", ExactName: true),
            default
        );
        EntityId queueId = Assert.Single(queues.Items).Id;
        using var receiveSession = broker.Management.CreateSession();
        var mgmtSw = Stopwatch.StartNew();
        ReceiveResult mgmtResult = await receiveSession.ReceiveAsync(
            new ReceiveRequest(
                queueId,
                Subqueue.Main,
                MaxMessages: 1,
                WaitSeconds: 1,
                Mode: DeliveryMode.PeekLock
            ),
            default
        );
        mgmtSw.Stop();
        Assert.True(mgmtResult.TimedOut);
        Assert.Empty(mgmtResult.Items);
        Assert.InRange(mgmtSw.ElapsedMilliseconds, 750, 5000);
        Assert.Equal(initialUtc, broker.Management.GetClock().UtcNow);
    }

    [Fact]
    public async Task Standalone_process_rejects_sqlite_with_manual_clock_and_runs_in_memory_manual_mode()
    {
        string nativeDll = typeof(ServiceBusLite.Native.Program).Assembly.Location;
        var tempDir = Directory.CreateTempSubdirectory("sbl-manual-clock-");
        try
        {
            // 1. SQLite + --manual-clock must fail fast on startup.
            string dbPath = Path.Combine(tempDir.FullName, "broker.db");
            var rejectStart = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            rejectStart.ArgumentList.Add(nativeDll);
            rejectStart.ArgumentList.Add("--manual-clock");
            rejectStart.Environment["SERVICEBUSLITE_METADATA_PATH"] = dbPath;
            using (var rejected = Process.Start(rejectStart)!)
            {
                string stderr = await rejected.StandardError.ReadToEndAsync();
                await rejected.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(1, rejected.ExitCode);
                Assert.Contains("SQLite", stderr, StringComparison.OrdinalIgnoreCase);
            }

            // 2. In-memory --manual-clock with --manual-clock-initial-time and local management works end-to-end.
            var initialUtc = new DateTimeOffset(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);
            for (int attempt = 0; ; attempt++)
            {
                var (amqpPort, adminPort) = FreePortPair();
                string instance = "mc" + Guid.NewGuid().ToString("N")[..12];

                var start = new ProcessStartInfo("dotnet")
                {
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true,
                };
                start.ArgumentList.Add(nativeDll);
                start.ArgumentList.Add("--manual-clock");
                start.ArgumentList.Add("--manual-clock-initial-time");
                start.ArgumentList.Add(initialUtc.ToString("O"));
                start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                );
                start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                );
                start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = "true";
                start.Environment[LocalManagementChannel.InstanceEnvironmentVariable] = instance;

                using var process = Process.Start(start)!;
                try
                {
                    await WaitForReadyLineAsync(process, TimeSpan.FromSeconds(20));

                    await using var mgmt = await LocalManagementClient.ConnectAsync(
                        new LocalManagementClientOptions
                        {
                            Instance = instance,
                            ConnectTimeout = TimeSpan.FromSeconds(5),
                            RequestTimeout = TimeSpan.FromSeconds(10),
                        }
                    );
                    Assert.True(mgmt.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
                    BrokerSummary brokerSummary = await mgmt.GetBrokerAsync(default);
                    Assert.Equal(BrokerClockMode.Manual, brokerSummary.ClockMode);
                    Assert.Equal(initialUtc, brokerSummary.BrokerUtcNow);

                    string connStr =
                        $"Endpoint=sb://127.0.0.1:{amqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
                    await using var client = new ServiceBusClient(connStr);
                    await using var sender = client.CreateSender("orders");
                    await using var receiver = client.CreateReceiver("orders");

                    await sender.ScheduleMessageAsync(
                        new ServiceBusMessage("standalone-tomorrow"),
                        initialUtc.AddDays(1)
                    );
                    await using (var emptyCheck = client.CreateReceiver("orders"))
                    {
                        Assert.Null(await emptyCheck.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));
                    }

                    BrokerClockStatus advanced = mgmt.Advance(TimeSpan.FromDays(1));
                    Assert.Equal(initialUtc.AddDays(1), advanced.UtcNow);

                    ServiceBusReceivedMessage? msg = await receiver.ReceiveMessageAsync(Wait);
                    Assert.NotNull(msg);
                    Assert.Equal("standalone-tomorrow", msg.Body.ToString());
                    await receiver.CompleteMessageAsync(msg);
                    return;
                }
                catch (StartupBindException) when (attempt < 2)
                {
                    // Concurrent test stole the ephemeral port before startup bind; retry with fresh ports.
                }
                finally
                {
                    if (!process.HasExited)
                    {
                        process.Kill(entireProcessTree: true);
                        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    }

                    DeleteDescriptorSafely(instance);
                }
            }
        }
        finally
        {
            tempDir.Delete(recursive: true);
        }
    }

    private sealed class StartupBindException(string message) : InvalidOperationException(message);

    private static async Task WaitForReadyLineAsync(Process process, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        var stderrTask = process.StandardError.ReadToEndAsync();
        while (true)
        {
            string? line = await process.StandardOutput.ReadLineAsync(cts.Token).ConfigureAwait(false);
            if (line is null)
            {
                string stderr = await stderrTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
                if (IsPortBindFailure(stderr))
                {
                    throw new StartupBindException(
                        $"Standalone broker failed to bind configured ports: {stderr}"
                    );
                }

                throw new InvalidOperationException(
                    $"Standalone broker exited before signaling readiness. Stderr: {stderr}"
                );
            }

            if (line.Contains("AMQP ready on", StringComparison.Ordinal))
            {
                return;
            }
        }
    }

    private static bool IsPortBindFailure(string stderr) =>
        stderr.Contains("Address already in use", StringComparison.OrdinalIgnoreCase)
        || stderr.Contains("AddressAlreadyInUse", StringComparison.OrdinalIgnoreCase)
        || stderr.Contains("Failed to bind", StringComparison.OrdinalIgnoreCase)
        || stderr.Contains("Only one usage of each socket address", StringComparison.OrdinalIgnoreCase)
        || stderr.Contains("EADDRINUSE", StringComparison.OrdinalIgnoreCase);

    private static void DeleteDescriptorSafely(string instance)
    {
        try
        {
            File.Delete(LocalManagementChannel.GetDescriptorPath(instance));
        }
        catch (IOException)
        {
        }
    }

    private static (int AmqpPort, int AdminPort) FreePortPair()
    {
        using var amqp = new TcpListener(IPAddress.Loopback, 0);
        amqp.Start();
        using var admin = new TcpListener(IPAddress.Loopback, 0);
        admin.Start();
        return (((IPEndPoint)amqp.LocalEndpoint).Port, ((IPEndPoint)admin.LocalEndpoint).Port);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class StandaloneBrokerFixture : IAsyncDisposable
    {
        private readonly QueueMetadataStore _store;
        private readonly AmqpHost _host;
        private readonly NativeAdministrationServer _admin;
        private readonly LocalManagementServer _localServer;

        private StandaloneBrokerFixture(
            QueueMetadataStore store,
            AmqpHost host,
            int amqpPort,
            NativeAdministrationServer admin,
            LocalManagementServer localServer,
            LocalManagementClient management
        )
        {
            _store = store;
            _host = host;
            _admin = admin;
            _localServer = localServer;
            Management = management;
            ConnectionString =
                $"Endpoint=sb://127.0.0.1:{amqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
            Administration = new ServiceBusAdministrationClient(
                $"Endpoint=sb://127.0.0.1:{admin.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
            );
        }

        public string ConnectionString { get; }
        public ServiceBusAdministrationClient Administration { get; }
        public LocalManagementClient Management { get; }

        public static async Task<StandaloneBrokerFixture> StartAsync(
            bool manualClock,
            DateTimeOffset? initialUtc = null
        )
        {
            TimeProvider clock = manualClock
                ? new ManualBrokerClock(initialUtc ?? DateTimeOffset.UtcNow)
                : TimeProvider.System;
            var store = new QueueMetadataStore { Clock = clock };
            AmqpHost? host = null;
            NativeAdministrationServer? admin = null;
            LocalManagementServer? localServer = null;
            try
            {
                int amqpPort;
                for (var attempt = 0; ; attempt++)
                {
                    amqpPort = FreePort();
                    host = new AmqpHost(amqpPort, store, timeProvider: clock);
                    try
                    {
                        host.Start();
                        break;
                    }
                    catch (Exception ex) when (attempt < 9 &&
                        ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
                    {
                        host.Dispose();
                        host = null;
                    }
                }

                admin = await NativeAdministrationServer.StartAsync(store, isReady: () =>
                    host.IsReady
                );
                string instance = "sm" + Guid.NewGuid().ToString("N")[..12];
                var reader = (NativeReader)host.CreateManagementReader(configFile: false);
                localServer = await LocalManagementServer.StartAsync(
                    new LocalManagementServerOptions
                    {
                        Enabled = true,
                        Instance = instance,
                        Reader = reader,
                        Sender = reader,
                        Receiver = reader,
                        Removal = reader,
                        ClockManager = host.ClockManager,
                    }
                );
                var management = await LocalManagementClient.ConnectAsync(
                    new LocalManagementClientOptions
                    {
                        Instance = instance,
                        Capability = localServer.Capability,
                    }
                );
                return new StandaloneBrokerFixture(
                    store,
                    host,
                    amqpPort,
                    admin,
                    localServer,
                    management
                );
            }
            catch
            {
                if (localServer is not null)
                {
                    await localServer.DisposeAsync();
                }

                if (admin is not null)
                {
                    await admin.DisposeAsync();
                }

                host?.Dispose();
                store.Dispose();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            await Management.DisposeAsync();
            await _localServer.DisposeAsync();
            await _admin.DisposeAsync();
            _host.Dispose();
            _store.Dispose();
        }
    }
}
