using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Management.FaultOperation;
using static ServiceBusLite.Management.FaultType;

namespace ServiceBusLite.Native.Tests;

[Collection("native-telemetry")]
public sealed class FaultInjectionTests
{
    private static NativeFaultManager Manager(FaultInjectionOptions options, DiagnosticHistory? history = null,
        TimeProvider? time = null) =>
        new(options, history, time ?? TimeProvider.System, _ => { });

    [Fact]
    public void Seeded_probability_is_reproducible_and_max_triggers_expire()
    {
        var options = new FaultInjectionOptions
        {
            Enabled = true,
            Seed = 1234,
            Rules =
            [
                new SaveFaultRule("prob", "Orders", Send, ServerBusy, Probability: 0.5, MaxTriggers: 20)
            ]
        };
        NativeFaultManager first = Manager(options);
        NativeFaultManager second = Manager(options);
        int firstTriggers = 0;
        int secondTriggers = 0;
        for (int i = 0; i < 100; i++)
        {
            if (first.Intercept(Send, "orders") is not null)
            {
                firstTriggers++;
            }

            if (second.Intercept(Send, "orders") is not null)
            {
                secondTriggers++;
            }
        }

        Assert.Equal(firstTriggers, secondTriggers);
        Assert.Equal(20, firstTriggers);
        Assert.Equal(20, first.GetRules().Rules.Single().TriggeredCount);
        Assert.Null(first.Intercept(Send, "orders"));
        Assert.Null(first.Intercept(Send, "other"));
        Assert.Null(first.Intercept(Receive, "orders"));
    }

    [Fact]
    public void Entity_filters_case_insensitive_dead_letter_and_manual_window_are_deterministic()
    {
        var clock = new FixedTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        NativeFaultManager manager = Manager(new FaultInjectionOptions
        {
            Enabled = true,
            Rules =
            [
                new SaveFaultRule("window", "Events/Subscriptions/All", Send, ServerBusy, MaxTriggers: 1,
                    ActiveFromUtc: clock.GetUtcNow().AddMinutes(1),
                    ActiveUntilUtc: clock.GetUtcNow().AddMinutes(2))
            ]
        }, time: clock);
        Assert.Null(manager.Intercept(Send, "events/subscriptions/all"));
        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.NotNull(manager.Intercept(Send, "EVENTS/SUBSCRIPTIONS/ALL"));
        Assert.Null(manager.Intercept(Send, "events/subscriptions/all"));
        Assert.Null(manager.Intercept(Send, "events/Subscriptions/all/$deadletterqueue"));
        Assert.Equal(1, manager.GetRules().Rules.Single().TriggeredCount);
    }

    [Fact]
    public void Inapplicable_lock_lost_rule_is_skipped_without_consuming_triggers()
    {
        NativeFaultManager manager = Manager(new FaultInjectionOptions
        {
            Enabled = true,
            Rules =
            [
                new SaveFaultRule("lock", "orders", Any, SessionLockLost, MaxTriggers: 1)
            ]
        });
        Assert.Null(manager.Intercept(Send, "orders"));
        Assert.Null(manager.Intercept(Receive, "orders"));
        Assert.Null(manager.Intercept(ServiceBusLite.Management.FaultOperation.Management, "orders"));
        Assert.Equal(0, manager.GetRules().Rules.Single().TriggeredCount);
        NativeFaultDecision? decision = manager.Intercept(Settle, "orders");
        Assert.NotNull(decision);
        Assert.Equal(SessionLockLost, decision.Type);
        Assert.Equal(Settle, decision.Operation);
        Assert.Equal(1, manager.GetRules().Rules.Single().TriggeredCount);
    }

    [Fact]
    public async Task Fault_history_prometheus_and_latency_cancellation_are_observable()
    {
        var history = new DiagnosticHistory();
        using var queue = new MessageQueue("orders") { History = history };
        var registry = new NativeEntityRegistry();
        registry.Register("orders", queue);
        NativeFaultManager manager = Manager(new FaultInjectionOptions
        {
            Enabled = true,
            Seed = 9,
            Rules =
            [
                new SaveFaultRule("send-busy", "orders", Send, ServerBusy, MaxTriggers: 1),
                new SaveFaultRule("slow", "orders", Send, Latency, MaxTriggers: 1, DelayMilliseconds: 5000)
            ]
        }, history);
        using var prometheus = new NativePrometheusMetrics(new NativeMetricSource(registry, history: history));
        Assert.NotNull(manager.Intercept(Send, "orders"));
        DiagnosticEvent injected = Assert.Single(history.ReadAfter().Events);
        Assert.Equal(DiagnosticEventKind.FaultInjected, injected.Kind);
        Assert.Equal("server_busy", injected.FaultType);
        Assert.Equal("send-busy", injected.FaultRuleId);
        Assert.Equal("orders", injected.EntityPath);

        string body = prometheus.Render();
        Assert.Contains(
            """servicebuslite_faults_injected_total{operation="send",fault_type="server_busy"} 1""",
            body);

        NativeFaultDecision? latency = manager.Intercept(Send, "orders");
        Assert.NotNull(latency);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => NativeFaultManager.WaitAsync(latency, cancelled.Token).AsTask());
        Assert.Equal(1, manager.GetRules().Rules.Single(rule => rule.Id == "slow").TriggeredCount);
    }

    [Fact]
    public async Task Low_level_send_fault_is_rejected_with_server_busy_and_not_enqueued()
    {
        int port = QueueDeliveryFixture.FreePort();
        using var queue = new MessageQueue("orders");
        var registry = new NativeEntityRegistry();
        registry.Register("orders", queue);
        NativeFaultManager faults = Manager(new FaultInjectionOptions
        {
            Enabled = true,
            Rules = [new SaveFaultRule("send-busy", "orders", Send, ServerBusy, MaxTriggers: 1)]
        });
        using var hook = new QueueDeliveryHook { Faults = faults };
        using var listener = new NativeListener(new NativeListenerOptions
        {
            Port = port,
            OperationTimeout = TimeSpan.FromSeconds(5),
            ShutdownTimeout = TimeSpan.FromSeconds(2),
        }, registry, new NativeListenerHooks { Delivery = hook, Faults = faults });
        listener.Start();
        AmqpConnection connection = await QueueDeliveryClient.ConnectAsync(port);
        try
        {
            AmqpSession session = await QueueDeliveryClient.OpenSessionAsync(connection);
            AmqpLink link = await QueueDeliveryClient.OpenLinkAsync(
                session, QueueDeliveryClient.SenderSettings("orders"));
            Outcome outcome = await QueueDeliveryClient.SendAsync(
                (SendingAmqpLink)link, QueueDeliveryClient.EncodeMessage("m1", "hello"));
            Rejected rejected = Assert.IsType<Rejected>(outcome);
            Assert.Equal("com.microsoft:server-busy", rejected.Error!.Condition.ToString());
            Assert.Empty(queue.Inspect(maxMessages: 10).Messages);
            Assert.Equal(1, faults.GetRules().Rules.Single().TriggeredCount);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public void Disabled_options_are_rejected_explicitly()
    {
        Assert.Throws<ArgumentException>(() => _ = new NativeFaultManager(
            new FaultInjectionOptions(), null, TimeProvider.System, _ => { }));
    }
}
