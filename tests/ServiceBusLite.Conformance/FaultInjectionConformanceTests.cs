using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Native;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Testing;
using Xunit;
using static ServiceBusLite.Management.FaultOperation;
using static ServiceBusLite.Management.FaultType;

namespace ServiceBusLite.Conformance;

public sealed class FaultInjectionConformanceTests
{
    private static ServiceBusClientOptions FastClient => new()
    {
        RetryOptions = new ServiceBusRetryOptions
        {
            MaxRetries = 0,
            TryTimeout = TimeSpan.FromSeconds(10)
        }
    };

    [Fact]
    public async Task ServerBusy_send_fails_twice_then_default_sdk_retry_succeeds_without_duplicates()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(Send, ServerBusy, "Orders", maxTriggers: 2);
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("hello-retry"));
        await using var receiver = client.CreateReceiver("orders");
        ServiceBusReceivedMessage? first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        Assert.Equal("hello-retry", first.Body.ToString());
        await receiver.CompleteMessageAsync(first);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        FaultRule current = Assert.Single(host.GetFaultRules(), item => item.Id == rule.Id);
        Assert.Equal(2, current.TriggeredCount);
    }

    [Fact]
    public async Task ServerBusy_receive_and_settle_retry_with_default_sdk_policy()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        await using (var setupClient = host.CreateClient())
        await using (var sender = setupClient.CreateSender("orders"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("receive-retry"));
        }

        FaultRule receiveRule = host.InjectFault(Receive, ServerBusy, "orders", maxTriggers: 2);
        await using var client = host.CreateClient();
        await using var receiver = client.CreateReceiver("orders");
        ServiceBusReceivedMessage? message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        Assert.Equal("receive-retry", message.Body.ToString());
        Assert.Equal(2, host.GetFaultRules().Single(rule => rule.Id == receiveRule.Id).TriggeredCount);
        host.ClearFaultRules();
        FaultRule settleRule = host.InjectFault(Settle, ServerBusy, "orders", maxTriggers: 2);
        await receiver.CompleteMessageAsync(message);
        Assert.Equal(2, host.GetFaultRules().Single(rule => rule.Id == settleRule.Id).TriggeredCount);
    }

    [Fact]
    public async Task MessageLockLost_on_settle_releases_lock_cleanly_for_redelivery()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(Settle, MessageLockLost, "orders", maxTriggers: 1);
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("lock-lost"));
        await using var receiver = client.CreateReceiver("orders");
        ServiceBusReceivedMessage? first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
            () => receiver.CompleteMessageAsync(first));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, failure.Reason);
        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
        ServiceBusReceivedMessage? redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(first.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
    }

    [Fact]
    public async Task MessageLockLost_on_renew_lock_releases_lock_cleanly_for_redelivery()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(RenewLock, MessageLockLost, "orders", maxTriggers: 1);
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("renew-lost"));
        await using var receiver = client.CreateReceiver("orders");
        ServiceBusReceivedMessage? first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
            () => receiver.RenewMessageLockAsync(first));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, failure.Reason);
        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
        ServiceBusReceivedMessage? redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(first.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
    }

    [Fact]
    public async Task SessionLockLost_on_session_settle_and_renew_surfaces_expected_reason()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("sessions") { RequiresSession = true });
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("sessions");
        await sender.SendMessageAsync(new ServiceBusMessage("session-lost") { SessionId = "alpha" });
        FaultRule settleRule = host.InjectFault(Settle, SessionLockLost, "sessions", maxTriggers: 1);
        await using (var session = await client.AcceptNextSessionAsync("sessions"))
        {
            ServiceBusReceivedMessage? message = await session.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
                () => session.CompleteMessageAsync(message));
            Assert.Equal(ServiceBusFailureReason.SessionLockLost, failure.Reason);
        }

        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == settleRule.Id).TriggeredCount);
        host.ClearFaultRules();
        FaultRule renewRule = host.InjectFault(RenewLock, SessionLockLost, "sessions", maxTriggers: 1);
        await using (var session = await client.AcceptNextSessionAsync("sessions"))
        {
            ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
                () => session.RenewSessionLockAsync());
            Assert.Equal(ServiceBusFailureReason.SessionLockLost, failure.Reason);
        }

        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == renewRule.Id).TriggeredCount);
        host.ClearFaultRules();
        await using (var session = await client.AcceptNextSessionAsync("sessions"))
        {
            ServiceBusReceivedMessage? redelivered = await session.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(redelivered);
            Assert.Equal(2, redelivered.DeliveryCount);
            await session.CompleteMessageAsync(redelivered);
        }
    }

    [Theory]
    [InlineData(FaultType.DetachLink)]
    [InlineData(FaultType.CloseConnection)]
    public async Task Forced_detach_and_connection_close_recover_on_subsequent_send(FaultType type)
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(Send, type, "orders", maxTriggers: 1);
        await using var client = host.CreateClient(new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 3,
                Delay = TimeSpan.FromMilliseconds(50),
                MaxDelay = TimeSpan.FromMilliseconds(200),
                TryTimeout = TimeSpan.FromSeconds(10)
            }
        });
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("after-" + type));
        await using var receiver = client.CreateReceiver("orders");
        ServiceBusReceivedMessage? message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(message);
        Assert.Equal("after-" + type, message.Body.ToString());
        await receiver.CompleteMessageAsync(message);
        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
    }

    [Fact]
    public async Task Latency_adds_bounded_delay_and_cancels_with_host_shutdown()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(Send, Latency, "orders", maxTriggers: 1, delayMilliseconds: 250);
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("orders");
        var stopwatch = Stopwatch.StartNew();
        await sender.SendMessageAsync(new ServiceBusMessage("delayed"));
        stopwatch.Stop();
        Assert.True(stopwatch.Elapsed >= TimeSpan.FromMilliseconds(200), $"Elapsed: {stopwatch.Elapsed}");
        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
    }

    [Fact]
    public async Task Latency_delay_cancels_when_the_client_link_closes()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("orders");
        FaultRule rule = host.InjectFault(Send, Latency, "orders", maxTriggers: 1, delayMilliseconds: 30000);
        var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("orders");
        var stopwatch = Stopwatch.StartNew();
        Task send = sender.SendMessageAsync(new ServiceBusMessage("cancelled"));
        while (host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount == 0 &&
               stopwatch.Elapsed < TimeSpan.FromSeconds(5))
        {
            await Task.Delay(10);
        }

        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == rule.Id).TriggeredCount);
        await client.DisposeAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => send).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(10), $"Elapsed: {stopwatch.Elapsed}");
        await sender.DisposeAsync();
    }

    [Fact]
    public async Task Manual_time_window_and_seeded_probability_are_deterministic()
    {
        var start = new DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.Zero);
        await using var host = await ServiceBusLiteHost.StartAsync(o =>
        {
            o.InitialTime = start;
            o.EnableFaultInjection = true;
            o.FaultInjectionSeed = 42;
        });
        await host.Administration.CreateQueueAsync("orders");
        FaultRule window = host.InjectFault(Send, ServerBusy, "orders", maxTriggers: 1,
            activeFromUtc: start.AddMinutes(1), activeUntilUtc: start.AddMinutes(2));
        await using var client = host.CreateClient(FastClient);
        await using (var sender = client.CreateSender("orders"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("before-window"));
            host.AdvanceTime(TimeSpan.FromMinutes(1));
            ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
                () => sender.SendMessageAsync(new ServiceBusMessage("inside-window")));
            Assert.Equal(ServiceBusFailureReason.ServiceBusy, failure.Reason);
        }

        host.AdvanceTime(TimeSpan.FromMinutes(1));
        await using (var sender = client.CreateSender("orders"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("after-window"));
        }

        Assert.Equal(1, host.GetFaultRules().Single(item => item.Id == window.Id).TriggeredCount);
        host.ClearFaultRules();

        FaultRule seeded = host.InjectFault(Send, ServerBusy, "orders", probability: 0.5, maxTriggers: 8);
        int triggered = 0;
        for (int i = 0; i < 8; i++)
        {
            await using var sender = client.CreateSender("orders");
            try
            {
                await sender.SendMessageAsync(new ServiceBusMessage("seeded-" + i));
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.ServiceBusy)
            {
                triggered++;
            }
        }

        FaultRule current = host.GetFaultRules().Single(item => item.Id == seeded.Id);
        Assert.Equal(triggered, current.TriggeredCount);
        Assert.InRange(triggered, 1, 7);
    }

    [Fact]
    public async Task Disabled_by_default_has_no_fault_surface_and_no_behavior_change()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("orders");
        Assert.Throws<NotSupportedException>(() => host.GetFaultRules());
        Assert.Throws<NotSupportedException>(() => host.InjectFault(Send, ServerBusy));
        Assert.Throws<NotSupportedException>(() => host.AddFaultRule(new SaveFaultRule(null, null, Send, ServerBusy)));
        Assert.Throws<NotSupportedException>(() => host.ClearFaultRules());
        Assert.Throws<NotSupportedException>(() => host.RemoveFaultRule("missing"));
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("normal"));
    }

    [Fact]
    public async Task Host_rejects_fault_rules_without_explicit_opt_in()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => ServiceBusLiteHost.StartAsync(o =>
        {
            o.FaultRules = [new SaveFaultRule(null, null, Send, ServerBusy)];
        }));
    }

    [Fact]
    public void Environment_configuration_is_strict_and_off_by_default()
    {
        Assert.Null(FaultInjectionEnvironment.Load(_ => null));
        Assert.Null(FaultInjectionEnvironment.Load(name =>
            name == FaultInjectionEnvironment.EnabledVariable ? "false" : null));

        Assert.Throws<InvalidOperationException>(() => FaultInjectionEnvironment.Load(name =>
            name == FaultInjectionEnvironment.EnabledVariable ? "maybe" : null));
        Assert.Throws<InvalidOperationException>(() => FaultInjectionEnvironment.Load(name =>
            name switch
            {
                FaultInjectionEnvironment.RulesJsonVariable => """[{"operation":"Send","type":"ServerBusy"}]""",
                _ => null
            }));
        Assert.Throws<InvalidOperationException>(() => FaultInjectionEnvironment.Load(name =>
            name switch
            {
                FaultInjectionEnvironment.EnabledVariable => "true",
                FaultInjectionEnvironment.RulesJsonVariable => "{not-json",
                _ => null
            }));
        Assert.Throws<InvalidOperationException>(() => FaultInjectionEnvironment.Load(name =>
            name switch
            {
                FaultInjectionEnvironment.EnabledVariable => "true",
                FaultInjectionEnvironment.RulesJsonVariable =>
                    """[{"operation":"Send","type":"Latency","delayMilliseconds":0}]""",
                _ => null
            }));

        FaultInjectionOptions? options = FaultInjectionEnvironment.Load(name =>
            name switch
            {
                FaultInjectionEnvironment.EnabledVariable => "true",
                FaultInjectionEnvironment.SeedVariable => "17",
                FaultInjectionEnvironment.RulesJsonVariable =>
                    """[{"entityPath":" Orders ","operation":"Send","type":"ServerBusy","maxTriggers":2,"probability":0.5}]""",
                _ => null
            });
        Assert.NotNull(options);
        Assert.True(options.Enabled);
        Assert.Equal(17, options.Seed);
        SaveFaultRule rule = Assert.Single(options.Rules!);
        Assert.Equal(Send, rule.Operation);
        Assert.Equal(ServerBusy, rule.Type);
        Assert.Equal(2, rule.MaxTriggers);
        Assert.Equal(0.5, rule.Probability);

        string path = Path.Combine(Path.GetTempPath(), $"sbl-faults-{Guid.NewGuid():N}.json");
        try
        {
            File.WriteAllText(path, """{"seed":5,"rules":[{"operation":"Receive","type":"Latency","delayMilliseconds":25}]}""");
            FaultInjectionOptions? fromFile = FaultInjectionEnvironment.Load(name =>
                name switch
                {
                    FaultInjectionEnvironment.EnabledVariable => "true",
                    FaultInjectionEnvironment.RulesPathVariable => path,
                    _ => null
                });
            Assert.NotNull(fromFile);
            Assert.Equal(5, fromFile.Seed);
            SaveFaultRule fileRule = Assert.Single(fromFile.Rules!);
            Assert.Equal(FaultOperation.Receive, fileRule.Operation);
            Assert.Equal(Latency, fileRule.Type);
            Assert.Equal(25, fileRule.DelayMilliseconds);
        }
        finally
        {
            File.Delete(path);
        }
    }
}

[Collection("telemetry")]
public sealed class FaultInjectionObservabilityTests
{
    [Fact]
    public async Task Injected_faults_are_tagged_in_logs_history_prometheus_and_http_admin()
    {
        string? originalLogs = Environment.GetEnvironmentVariable("SERVICEBUSLITE_OPERATION_LOGS");
        string? originalOtel = Environment.GetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED");
        string? originalDisabled = Environment.GetEnvironmentVariable("OTEL_SDK_DISABLED");
        Environment.SetEnvironmentVariable("SERVICEBUSLITE_OPERATION_LOGS", "true");
        Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", "false");
        Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", "true");
        TextWriter originalOut = Console.Out;
        var captured = new StringWriter();
        Console.SetOut(TextWriter.Synchronized(captured));
        try
        {
            int port = FreePort();
            using var host = new AmqpHost(port, faultInjection: new FaultInjectionOptions
            {
                Enabled = true,
                Seed = 7,
                Rules = [new SaveFaultRule("send-busy", "orders", Send, ServerBusy, MaxTriggers: 1)]
            });
            await using var server = await QueueAdministrationServer.StartAsync(
                isReady: () => host.IsReady, prometheusEnabled: true,
                hooks: new NativeAdministrationHooks
                {
                    MetricsWriter = host.DiagnosticsSource.Prometheus.WriteResponseAsync,
                    StartOperation = NativeTelemetry.StartHttpOperation,
                    Faults = host.Faults
                });
            host.Start();
            await using var client = new ServiceBusClient(
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManagedSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
                new ServiceBusClientOptions
                {
                    RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
                });
            await using var sender = client.CreateSender("orders");
            ServiceBusException failure = await Assert.ThrowsAsync<ServiceBusException>(
                () => sender.SendMessageAsync(new ServiceBusMessage("fault-observed")));
            Assert.Equal(ServiceBusFailureReason.ServiceBusy, failure.Reason);

            host.Faults!.AddRule(new SaveFaultRule("admin-busy", "orders", ServiceBusLite.Management.FaultOperation.Management, ServerBusy, MaxTriggers: 1));
            using var http = new HttpClient { BaseAddress = server.Endpoint };
            using var adminFailure = await http.GetAsync("/orders");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, adminFailure.StatusCode);

            using var metrics = await http.GetAsync("/metrics");
            metrics.EnsureSuccessStatusCode();
            string prometheus = await metrics.Content.ReadAsStringAsync();
            Assert.Matches(
                """servicebuslite_faults_injected_total\{operation="send",fault_type="server_busy"\} 1""",
                prometheus);
            Assert.Matches(
                """servicebuslite_faults_injected_total\{operation="management",fault_type="server_busy"\} 1""",
                prometheus);

            ActivityPage page = host.CreateManagementReader() is IActivityReader reader
                ? reader.ReadActivity(new ActivityQuery(host.History.BrokerInstanceId,
                    host.History.ReadAfter().Next.Position, Result: "FaultInjected"))
                : throw new InvalidOperationException();
            Assert.Contains(page.Events, item =>
                item.FaultType == "server_busy" && item.FaultRuleId == "send-busy");
            Assert.Contains(page.Events, item =>
                item.FaultType == "server_busy" && item.FaultRuleId == "admin-busy");

            string[] lines = captured.ToString().Split('\n',
                StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            var faultLogs = new List<JsonElement>();
            foreach (string line in lines)
            {
                try
                {
                    using var document = JsonDocument.Parse(line);
                    if (document.RootElement.TryGetProperty("event", out JsonElement kind) &&
                        kind.GetString() == "operation" &&
                        document.RootElement.TryGetProperty("fault_injected", out JsonElement faulted) &&
                        faulted.GetBoolean())
                    {
                        faultLogs.Add(document.RootElement.Clone());
                    }
                }
                catch (JsonException)
                {
                }
            }

            Assert.Contains(faultLogs, log =>
                log.GetProperty("fault_type").GetString() == "server_busy" &&
                log.GetProperty("fault_rule_id").GetString() == "send-busy" &&
                log.GetProperty("fault_operation").GetString() == "send" &&
                log.GetProperty("outcome").GetString() == "failure");
            Assert.Contains(faultLogs, log =>
                log.GetProperty("fault_rule_id").GetString() == "admin-busy" &&
                log.GetProperty("fault_operation").GetString() == "management");
            Assert.DoesNotContain("fault-observed", captured.ToString(), StringComparison.Ordinal);
        }
        finally
        {
            Console.SetOut(originalOut);
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OPERATION_LOGS", originalLogs);
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", originalOtel);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", originalDisabled);
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
